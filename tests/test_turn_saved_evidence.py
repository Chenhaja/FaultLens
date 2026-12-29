"""Saved observations at the claimed Conversation Turn and native Worker seams."""
from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from psycopg.types.json import Jsonb

from faultlens.harness import run_turn
from faultlens.investigations import cleanup_evidence
from faultlens.react_loop import AgentRunStatus
from faultlens.tokens import load_tokenizer
from test_investigation_delivery_postgres import delivery_db, isolated_delivery_settings  # noqa: F401
from test_turn_loki_queries import _claimed_turn, _observations, _report_reply, _tool_reply, loki  # noqa: F401


@pytest.fixture(scope="module")
def token_counter():
    default = Path(__file__).resolve().parents[1] / ".local" / "deepseek-v41"
    return load_tokenizer(os.environ.get("FAULTLENS_TEST_TOKENIZER_PATH", str(default)))


def _snapshot(pool, turn_id, source, connection, value, *, warnings=(), age=0):
    identifier = uuid4()
    with pool.connection() as conn:
        conn.execute("""
            INSERT INTO turn_evidence (id,conversation_id,turn_id,model_turn,call_id,source,target,
                connection_id,executed_at,completeness,value,warnings)
            SELECT %s,conversation_id,id,1,'saved',%s,'api',%s,
                   clock_timestamp()-make_interval(secs => %s),'partial',%s,%s FROM turns WHERE id=%s
        """, (identifier, source, connection, age, Jsonb(value), Jsonb(list(warnings)), turn_id))
    return str(identifier)


def test_claimed_turn_explicitly_pages_its_saved_snapshot_without_a_source_request(delivery_db, loki, token_counter):
    first = 'synthetic first saved observation ' * 9
    value = [first, 'synthetic second saved observation ' * 16, 'oversized synthetic record ' * 400]
    pages = []
    limit = 590

    async def complete(_settings, messages, *, tools):
        observed = _observations(messages)
        if not observed:
            assert 'loki_read_evidence' in {schema['function']['name'] for schema in tools}
            return _tool_reply(('first', 'loki_read_evidence', {'evidence_id': evidence_id, 'limit': limit}))
        _, result = observed[-1]
        assert result['status'] == 'success' and result['requeried'] is False
        assert result['evidence_ids'] == [evidence_id]
        assert token_counter.estimate_tool_content(json.dumps(result, ensure_ascii=False)) <= limit
        page = result['data']
        assert page['source'] == 'loki' and page['source_completeness'] == 'partial'
        assert page['source_warnings_in_records'] is True
        pages.append(page)
        if page['has_more']:
            cursor = result['next_cursor']
            assert isinstance(cursor, str) and cursor.startswith('v1.') and page['view_partial']
            assert len(pages) <= 4
            return _tool_reply((f'page-{len(pages)}', 'loki_read_evidence', {
                'evidence_id': evidence_id, 'limit': limit, 'cursor': cursor,
            }))
        return _report_reply()

    turn = _claimed_turn(delivery_db, complete, loki_url=loki.url, token_counter=token_counter, model_name='deepseek-flash',
                         evidence_retention_seconds=3600, evidence_retention_max_bytes=1_000_000)
    evidence_id = _snapshot(delivery_db, UUID(turn.turn_id), 'loki', loki.url, value, warnings=['synthetic warning'])
    assert asyncio.run(run_turn(turn)).status is AgentRunStatus.REPORT
    records = [record for page in pages for record in page['records']]
    assert [record for record in records if record['path'].startswith('/value/')] == [
        {'path': '/value/0', 'value': first}, {'path': '/value/1', 'value': value[1]},
        {'path': '/value/2', 'oversized': True},
    ]
    assert {'path': '/warnings/0', 'value': 'synthetic warning'} in records
    assert not loki.calls


@pytest.mark.parametrize('tools_disabled_next', [False, True], ids=['tools-enabled', 'no-tools-compensation'])
def test_retirement_withholds_an_already_read_page_from_the_next_model_request(
    delivery_db, loki, token_counter, tools_disabled_next,
):
    secret = 'synthetic payload that must not be represented again'
    requests = 0

    async def complete(_settings, messages, *, tools):
        nonlocal requests
        requests += 1
        if requests == 1:
            return _tool_reply(('first', 'loki_read_evidence', {'evidence_id': evidence_id}))
        if requests == 2:
            assert secret in json.dumps(messages)
            cleanup_evidence(delivery_db, retention_seconds=3600, max_bytes=0)
            if tools_disabled_next:
                return {'choices': [{'finish_reason': 'length', 'message': {'role': 'assistant', 'content': None}}]}
            return _tool_reply(('old-id', 'loki_read_evidence', {'evidence_id': evidence_id}))
        assert requests == 3 and (tools == []) is tools_disabled_next
        assert secret not in json.dumps(messages)
        if not tools_disabled_next:
            observed = _observations(messages)
            assert [call_id for call_id, _ in observed] == ['first', 'old-id']
            assert [result['status'] for _, result in observed] == ['unavailable', 'unavailable']
        else:
            assert 'turn_tool_history' in json.dumps(messages) and 'unavailable' in json.dumps(messages)
        return _report_reply()

    turn = _claimed_turn(delivery_db, complete, loki_url=loki.url, token_counter=token_counter, model_name='deepseek-flash',
                         evidence_retention_seconds=3600)
    evidence_id = _snapshot(delivery_db, UUID(turn.turn_id), 'loki', loki.url, [secret])
    assert asyncio.run(run_turn(turn)).status is (AgentRunStatus.HANDOFF if tools_disabled_next else AgentRunStatus.REPORT)
    assert requests == 3 and not loki.calls
