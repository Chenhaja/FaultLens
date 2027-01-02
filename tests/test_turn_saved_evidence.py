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
from faultlens.investigations import cleanup_evidence, cleanup_reports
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


@pytest.mark.parametrize('transcript', [True, False], ids=['replay', 'transcript-off'])
def test_native_observation_only_replays_bounded_history_and_report_survives_cleanup(app: Harness, loki, transcript):
    from test_recovery_http import ONCE, supervised
    from test_turn_loki_queries import LOGS, REPORT

    app.env.update(FAULTLENS_LOKI_URL=loki.url, FAULTLENS_LOKI_TIMEOUT_SECONDS='2',
                   FAULTLENS_MAX_INPUT_TOKENS='24576', FAULTLENS_MODEL_CONTEXT_TOKENS='24704',
                   FAULTLENS_MAX_CONTEXT_BYTES='131072', FAULTLENS_MAX_RESPONSE_BYTES='32768')
    saved_payload = 'synthetic-native-log-observation ' + ' alpha beta gamma delta' * 3_000
    loki.payload = {'status': 'success', 'data': {'resultType': 'streams', 'result': [
        {'stream': {'app': 'api', 'private_field': 'fixture-private-value'},
         'values': [['1700000000000000000', saved_payload]]},
    ]}}
    counter = load_tokenizer(app.env['FAULTLENS_TOKENIZER_PATH'])
    assert len(counter.tokenizer.encode(saved_payload, add_special_tokens=False).ids) > 8_000
    app.replies = [_tool_reply(('query', 'loki_query_logs', LOGS)), _report_reply()]
    app.start()
    created = app.client.post('/api/conversations', json={'include_history_transcript': transcript})
    assert created.status_code == 201
    conversation = created.json()['id']
    assert app.send(conversation, 'Inspect the configured log source').status_code == 202
    assert supervised(app, ONCE + 'worker.main()').wait(timeout=25) == 0, app.log_text()
    first = app.history(conversation)
    investigation = first['active_investigation']['id']
    report_id = first['messages'][-1]['id']
    assert first['messages'][-1]['content'] == REPORT
    assert len(app.calls) == 2 and len(loki.calls) == 1
    assert 'loki_read_evidence' not in {schema['function']['name'] for schema in app.calls[0]['body']['tools']}
    observation, = [item for item in app.calls[1]['body']['messages'] if item['role'] == 'tool']
    content = json.loads(observation['content'])
    assert content['status'] == 'success' and content['truncated'] is True
    assert content['truncation_reason'] == 'tool_result_token_limit'
    assert 'evidence_id' not in observation['content']
    preview = content['body_preview']['data']['data']['result'][0]
    assert preview['stream']['private_field'] == '[REDACTED]'
    assert preview['values'][0][1].startswith('synthetic-native-log-observation')
    assert saved_payload not in observation['content'] and 'fixture-private-value' not in observation['content']
    assert len(counter.tokenizer.encode(observation['content'], add_special_tokens=False).ids) <= 8_000

    # Drive the existing maintenance boundary at zero legacy capacity rather
    # than waiting for its periodic scheduler; observe only HTTP availability.
    with ConnectionPool(app.env['FAULTLENS_DATABASE_DSN']) as conn_pool:
        cleanup_evidence(conn_pool, retention_seconds=0, max_bytes=0)
        cleanup_reports(conn_pool, retention_seconds=0, max_bytes=0)
    endpoint = f'/api/investigations/{investigation}'
    detail = app.client.get(endpoint).json()
    assert detail['report'] == REPORT and detail['report_available']
    assert detail['evidence'] == [] and app.client.get(f'{endpoint}/evidence').json()['evidence'] == []
    assert 'synthetic-native-log-observation' not in json.dumps(detail)
    selectable = app.client.get('/api/investigations/references').json()['investigations']
    assert selectable == [{'id': investigation, 'status': 'completed', 'report_id': report_id, 'report': REPORT}]

    app.replies = [app.reply, app.reply]
    assert app.send(conversation, 'Explain what was known at the time').status_code == 202
    assert supervised(app, ONCE + 'worker.main()').wait(timeout=25) == 0, app.log_text()
    replay = [item['content'] for item in app.calls[-1]['body']['messages'] if item['role'] == 'tool']
    assert [json.loads(body) for body in replay] == ([content] if transcript else [])
    assert app.history(conversation, 'succeeded')['messages'][-1]['content'] == '模型审计回答'
    target = app.create()
    assert app.send(target, 'Explain the expressly attached report', reference_ids=[investigation]).status_code == 202
    assert supervised(app, ONCE + 'worker.main()').wait(timeout=25) == 0, app.log_text()
    referenced, = runtime_items(app.calls[-1]['body'], 'referenced_reports')
    assert referenced['data'][0]['report'] == REPORT
    assert not any(item['role'] == 'tool' for item in app.calls[-1]['body']['messages'])
    assert 'synthetic-native-log-observation' not in json.dumps(app.calls[-1]['body'])
    assert len(loki.calls) == 1 and len(app.calls) == 4 and not app.reply_overflow


@pytest.mark.parametrize('connection', ['same', 'removed', 'changed', 'egress-off'])
def test_native_history_omits_whole_unavailable_observation_batch(app: Harness, loki, connection):
    from test_loki_http import LokiFixture
    from test_recovery_http import ONCE, supervised
    from test_turn_loki_queries import LOGS, _report_reply

    app.env.update(FAULTLENS_LOKI_URL=loki.url, FAULTLENS_MAX_INPUT_TOKENS='8192',
                   FAULTLENS_MODEL_CONTEXT_TOKENS='8320', FAULTLENS_MAX_CONTEXT_BYTES='32768')
    app.start()
    conversation = app.create()
    accepted = app.send(conversation, 'Read observations and a separate local statement')
    source_id = accepted.json()['user_message_id']
    arguments = {**LOGS, 'query': '{app="historical-only-query"}'}
    local = {'message_id': source_id, 'offset': 0}
    app.replies = [_tool_reply(('observe', 'loki_query_logs', arguments), ('sibling', 'read_context_message', local)),
                   _tool_reply(('unrelated', 'read_context_message', local)), _report_reply()]
    assert supervised(app, ONCE + 'worker.main()').wait(timeout=25) == 0, app.log_text()
    app.history(conversation, 'handed_off')
    replacement = LokiFixture() if connection == 'changed' else None
    try:
        if connection == 'removed':
            del app.env['FAULTLENS_LOKI_URL']
        elif replacement is not None:
            app.env['FAULTLENS_LOKI_URL'] = replacement.url
        elif connection == 'egress-off':
            app.env['FAULTLENS_MODEL_ALLOW_EGRESS'] = 'false'
        assert app.send(conversation, 'Use only currently authorized history').status_code == 202
        app.replies = [app.reply]
        assert supervised(app, ONCE + 'worker.main()').wait(timeout=25) == 0, app.log_text()
        if connection == 'egress-off':
            assert len(app.calls) == 3
            assert app.history(conversation, 'failed')['turns'][-1]['error_code'] == 'egress_denied'
        else:
            request = app.calls[-1]['body']
            batches = [item['tool_calls'] for item in request['messages'] if item.get('tool_calls')]
            assert [[call['function']['name'] for call in batch] for batch in batches] == (
                [['loki_query_logs', 'read_context_message'], ['read_context_message']]
                if connection == 'same' else [['read_context_message']]
            )
            requested_ids = [call['id'] for batch in batches for call in batch]
            assert [item['tool_call_id'] for item in request['messages'] if item['role'] == 'tool'] == requested_ids
            assert ('historical-only-query' in json.dumps(request)) is (connection == 'same')
            assert 'observation_connection' not in json.dumps(request)
            assert app.history(conversation, 'succeeded')['messages'][-1]['content'] == '模型审计回答'
            assert len(app.calls) == 4 and not app.reply_overflow
        assert len(loki.calls) == 1 and (replacement is None or not replacement.calls)
    finally:
        if replacement is not None:
            replacement.close()
