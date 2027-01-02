"""Saved observations at the claimed Conversation Turn and native Worker seams."""
from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

from faultlens.harness import run_turn
from faultlens.investigations import cleanup_evidence
from faultlens.persistence.postgres.conversation_repository import deliver_turn
from faultlens.react_loop import AgentRunResult, AgentRunStatus
from faultlens.tokens import load_tokenizer
from test_conversation_http import Harness, app, runtime_items  # noqa: F401
from test_investigation_delivery_postgres import _seed_turn, delivery_db, isolated_delivery_settings  # noqa: F401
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
                return {'choices': [{'finish_reason': 'stop', 'message': {'role': 'assistant', 'content': None}}]}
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


def test_read_is_scoped_to_owned_or_delivered_selected_turn_and_exact_config(delivery_db, loki, token_counter):
    conversation, _, origin = _seed_turn(delivery_db)
    linked = _snapshot(delivery_db, origin, 'loki', loki.url, ['delivered observation'])
    investigation = deliver_turn(delivery_db, conversation, origin, [],
                                 AgentRunResult(AgentRunStatus.HANDOFF, report='Need more information'))
    _, _, failed = _seed_turn(delivery_db, conversation)
    failed_link = _snapshot(delivery_db, failed, 'loki', loki.url, ['failed linked data'])
    deliver_turn(delivery_db, conversation, failed, [], AgentRunResult(AgentRunStatus.FAILED, error_code='fixture_failure'),
                 selected_investigation_id=investigation)
    _, _, unlinked = _seed_turn(delivery_db, conversation)
    orphan = _snapshot(delivery_db, unlinked, 'loki', loki.url, ['cancelled unlinked data'])
    with delivery_db.connection() as conn:
        conn.execute("UPDATE turns SET status='cancelled' WHERE id=%s", (unlinked,))
    _, _, foreign = _seed_turn(delivery_db)
    outsider = _snapshot(delivery_db, foreign, 'loki', loki.url, ['foreign data'])
    requests = 0

    async def complete(_settings, messages, *, tools):
        nonlocal requests
        requests += 1
        wire = json.dumps(messages)
        if requests == 1:
            assert failed_link not in wire and expired not in wire
            return _tool_reply(*((name, 'loki_read_evidence', {'evidence_id': identifier})
                                 for name, identifier in identifiers.items()))
        assert requests == 2
        results = dict(_observations(messages))
        assert list(results) == list(identifiers)
        assert all(results[name]['status'] == 'success' for name in ('own', 'linked'))
        assert all(results[name] == {'status': 'unavailable', 'data': None, 'next_cursor': None,
                                     'requeried': False, 'evidence_ids': []}
                   for name in identifiers if name not in ('own', 'linked'))
        assert 'delivered observation' in wire and 'own snapshot' in wire
        assert not any(needle in wire for needle in ('failed linked data', 'cancelled unlinked data',
                                                     'foreign data', 'wrong source', 'wrong connection', 'old payload'))
        return _report_reply()

    turn = _claimed_turn(delivery_db, complete, conversation_id=conversation, loki_url=loki.url,
                         token_counter=token_counter, model_name='deepseek-flash', evidence_retention_seconds=3600)
    owner = UUID(turn.turn_id)
    expired = _snapshot(delivery_db, owner, 'loki', loki.url, ['old payload'], age=3601)
    identifiers = {
        'own': _snapshot(delivery_db, owner, 'loki', loki.url, ['own snapshot']),
        'wrong-source': _snapshot(delivery_db, owner, 'tempo', loki.url, ['wrong source']),
        'wrong-connection': _snapshot(delivery_db, owner, 'loki', loki.url + '/other', ['wrong connection']),
        'linked': linked, 'failed': failed_link, 'unlinked': orphan, 'foreign': outsider, 'expired': expired,
    }
    assert asyncio.run(run_turn(turn)).status is AgentRunStatus.REPORT
    assert requests == 2 and not loki.calls


def test_native_worker_reads_and_retires_linked_evidence_without_requery(app: Harness, loki):
    from test_turn_loki_queries import LOGS

    app.env.update(FAULTLENS_LOKI_URL=loki.url, FAULTLENS_LOKI_TIMEOUT_SECONDS='2',
                   FAULTLENS_MAX_INPUT_TOKENS='8192', FAULTLENS_MODEL_CONTEXT_TOKENS='8320',
                   FAULTLENS_MAX_CONTEXT_BYTES='32768', FAULTLENS_MAX_RESPONSE_BYTES='32768')
    saved_payload = 'synthetic-native-saved-observation'
    loki.payload = {'status': 'success', 'data': {'resultType': 'streams', 'result': [
        {'stream': {'app': 'api'}, 'values': [['1700000000000000000', saved_payload]]},
    ]}}
    app.replies = [_tool_reply(('query', 'loki_query_logs', LOGS)),
                   _tool_reply(('clarify', 'ask_user', {'question': 'Which region?',
                                                       'missing_information_significance': 'Determines scope'}))]
    app.start()
    app.worker()
    app.wait_for_worker_startup(timeout=30)
    conversation = app.create()
    assert app.send(conversation, 'Inspect saved log evidence before investigating further').status_code == 202
    first = app.history(conversation, 'handed_off')
    investigation = first['active_investigation']['id']
    _, observation = _observations(app.calls[1]['body']['messages'])[0]
    identifier, = observation['evidence_ids']
    endpoint = f'/api/investigations/{investigation}'
    snapshot_endpoint = f'{endpoint}/evidence/{identifier}'
    original_detail = app.client.get(endpoint).json()
    card, = original_detail['evidence']
    assert (card['id'], card['source'], card['target'], card['available']) == (identifier, 'loki', 'logs', True)
    assert card['query'] is None and 'value' not in card
    assert app.client.get(f'{endpoint}/evidence').json()['evidence'] == [card]
    snapshot = app.client.get(snapshot_endpoint)
    assert snapshot.status_code == 200
    assert snapshot.json()['value']['data']['result'][0]['values'] == [['1700000000000000000', saved_payload]]
    origin_calls = original_detail['tool_calls']
    assert [(call['tool_name'], call['model_turn'], call['call_index']) for call in origin_calls] == [
        ('loki_query_logs', 1, 0), ('ask_user', 2, 0),
    ]
    assert all(call['result'] == {} for call in origin_calls)
    assert identifier not in json.dumps(origin_calls) and saved_payload not in json.dumps(original_detail)

    def read_linked(body):
        assert not runtime_items(body, 'running_investigation')
        assert investigation not in json.dumps(body) and identifier not in json.dumps(body)
        return _tool_reply(('read', 'loki_read_evidence', {'evidence_id': identifier}))

    def retire_after_page(body):
        assert _observations(body['messages'])[-1][1]['status'] == 'success'
        assert saved_payload in json.dumps(body)
        with ConnectionPool(app.env['FAULTLENS_DATABASE_DSN']) as conn_pool:
            cleanup_evidence(conn_pool, retention_seconds=3600, max_bytes=0)
        retired_detail = app.client.get(endpoint).json()
        tombstone, = retired_detail['evidence']
        assert (tombstone['id'], tombstone['available'], tombstone['unavailable_reason']) == (identifier, False, 'capacity')
        assert tombstone['source'] is None and tombstone['warnings'] == [] and 'value' not in tombstone
        assert {**retired_detail, 'evidence': [card]} == original_detail
        assert app.client.get(f'{endpoint}/evidence').json()['evidence'] == [tombstone]
        unavailable = app.client.get(snapshot_endpoint)
        assert unavailable.status_code == 410 and saved_payload not in unavailable.text
        return _tool_reply(('retired', 'loki_read_evidence', {'evidence_id': identifier}))

    def report_without_retired(body):
        assert [result['status'] for _, result in _observations(body['messages'])] == ['unavailable', 'unavailable']
        assert saved_payload not in json.dumps(body)
        assert not runtime_items(body, 'running_investigation')
        assert investigation not in json.dumps(body)
        return _report_reply()

    app.replies.extend([read_linked, retire_after_page, report_without_retired])
    assert app.send(conversation, 'The region is EU').status_code == 202
    final = app.history(conversation, 'succeeded')
    assert len(final['turns']) == 2 and final['turns'][-1]['investigation_id'] == investigation
    detail = app.client.get(endpoint).json()
    tombstone, = detail['evidence']
    assert (tombstone['id'], tombstone['available'], tombstone['unavailable_reason']) == (identifier, False, 'capacity')
    assert app.client.get(snapshot_endpoint).status_code == 410
    assert detail['tool_calls'][:2] == origin_calls
    assert [(call['tool_name'], call['model_turn'], call['call_index']) for call in detail['tool_calls'][2:]] == [
        ('loki_read_evidence', 1, 0), ('loki_read_evidence', 2, 0),
    ]
    assert all(call['result'] == {} for call in detail['tool_calls'])
    assert saved_payload not in json.dumps(detail) and identifier not in json.dumps(detail['tool_calls'])
    assert len(loki.calls) == 1 and len(app.calls) == 5 and not app.reply_overflow
