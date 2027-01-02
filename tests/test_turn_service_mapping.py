"""Service mapping through the assembled claimed Turn, Tool Pipeline, and PostgreSQL."""
from __future__ import annotations

import asyncio
from dataclasses import replace
import json
import os
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID, uuid4

import httpx
import pytest

from faultlens.bootstrap import assemble_claimed_turn, complete_conversation
from faultlens.harness import Sessions, run_turn
from faultlens.investigation_view import investigation_view
from faultlens.investigations import cleanup_evidence
from faultlens.persistence.postgres.conversation_repository import running_investigation_context
from faultlens.react_loop import AgentRunStatus
from faultlens.service_mappings import list_mappings
from faultlens.safety import SensitivePolicy
from faultlens.tokens import load_tokenizer
from faultlens.tool_registry import build_default_registry
from test_conversation_http import Harness, app, runtime_items, stream_reply  # noqa: F401
from test_recovery_http import ONCE, supervised
from test_investigation_delivery_postgres import _row, _seed_turn, delivery_db, isolated_delivery_settings
from test_turn_loki_queries import loki
from test_turn_tempo_search import tempo


LOKI = "https://loki.invalid"
MAPPING = {"service": "checkout", "source": "loki", "query_identifier": "app",
           "status": "candidate", "uncertainty": "deployment scope unknown"}
TOOL = "submit_service_mapping"


def _call(call_id, arguments, name=TOOL):
    return {"id": call_id, "type": "function", "function": {"name": name, "arguments": json.dumps(arguments)}}


def _batch(*calls):
    return {"choices": [{"finish_reason": "tool_calls", "message": {"role": "assistant", "tool_calls": list(calls)}}]}


def _answer():
    return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "Mapping reviewed."}}]}


def _claim(pool, model, *, conversation=None, display_independent=False, archive_tool_history=False, **settings_overrides):
    conversation, _, turn = _seed_turn(pool, conversation)
    attempt = uuid4()
    with pool.connection() as conn:
        existing = conn.execute("SELECT id FROM worker_runs WHERE exited_at IS NULL AND reconciled_at IS NULL").fetchone()
        worker = existing["id"] if existing is not None else uuid4()
        if existing is None:
            conn.execute("INSERT INTO worker_runs(id) VALUES (%s)", (worker,))
        conn.execute("UPDATE turns SET status='running',attempt_id=%s,worker_run_id=%s WHERE id=%s",
                     (attempt, worker, turn))

    def owned(conn, turn_id, attempt_id):
        return conn.execute("SELECT id,status FROM turns WHERE id=%s AND attempt_id=%s AND worker_run_id=%s",
                            (turn_id, attempt_id, worker)).fetchone()

    settings = SimpleNamespace(**(dict(
        dsn="dbname=fixture", auth_password="", model_key="", sensitive_secrets=(), sensitive_fields=(),
        sensitive_patterns=(), model_name="stub", thinking="disabled", max_output_tokens=128,
        max_context=65_536, max_input_tokens=8192, token_reserve=0,
        token_counter=SimpleNamespace(estimate=lambda _: 100), tempo_url=None, prometheus_url=None,
        tempo_username=None, tempo_password=None, tempo_bearer_token=None,
        tempo_timeout=1, tempo_max_response=2048, tempo_max_traces=10,
        loki_url=LOKI, loki_username=None, loki_password=None, loki_bearer_token=None,
        loki_timeout=1, loki_max_response=2048, loki_max_entries=10, loki_max_points=10,
        allow_egress=False, allow_insecure_monitoring_http=False,
    ) | settings_overrides))
    return assemble_claimed_turn(
        pool=pool, settings=settings, policy=SensitivePolicy(settings), registry=build_default_registry(),
        conversation_id=conversation, turn_id=str(turn), attempt_id=attempt, worker_run_id=worker,
        complete=model, owned=owned, settle_cancel=lambda *_: None, publish_validated=lambda _: None,
        display_independent=display_independent, archive_tool_history=archive_tool_history,
    )


def _tool_results(messages):
    return {m["tool_call_id"]: json.loads(m["content"]) for m in messages if m["role"] == "tool"}


@pytest.mark.parametrize('case', ['same-turn', 'earlier-report', 'transcript-off', 'wrong-target',
                                  'partial', 'truncated', 'foreign-conversation', 'incomplete-batch'])
def test_native_verified_mapping_uses_only_complete_visible_observations(app: Harness, loki, case):
    import psycopg
    from test_turn_loki_queries import LOGS, REPORT, _report_reply

    app.env.update(FAULTLENS_LOKI_URL=loki.url, FAULTLENS_LOKI_TIMEOUT_SECONDS='2',
                   FAULTLENS_MAX_INPUT_TOKENS='24576', FAULTLENS_MODEL_CONTEXT_TOKENS='24704',
                   FAULTLENS_MAX_CONTEXT_BYTES='131072', FAULTLENS_MAX_RESPONSE_BYTES='32768')
    line = 'visible log material' + (' alpha beta gamma delta' * 3_000 if case == 'truncated' else '')
    loki.payload = {'status': 'success', 'data': {'resultType': 'streams', 'result': [
        {'stream': {'app': 'api'}, 'values': [['1700000000000000000', line]]},
    ]}, 'warnings': ['synthetic incomplete sample'] if case == 'partial' else []}
    source_reply = _batch(_call('observation', LOGS, 'loki_query_logs'))
    arguments = {**MAPPING, 'status': 'verified',
                 'query_identifier': '{app="wrong"}' if case == 'wrong-target' else LOGS['query']}
    mapping_reply = _batch(_call('mapping', arguments))
    app.start()
    response = app.client.post('/api/conversations', json={'include_history_transcript': case != 'transcript-off'})
    assert response.status_code == 201
    original = response.json()['id']
    assert app.send(original, 'Read the configured service log range').status_code == 202
    app.replies = [source_reply, mapping_reply, _report_reply()] if case == 'same-turn' else [source_reply, _report_reply()]
    assert supervised(app, ONCE + 'worker.main()').wait(timeout=25) == 0, app.log_text()
    assert app.history(original)['messages'][-1]['content'] == REPORT
    if case == 'incomplete-batch':
        # A historical incomplete member set is an upgrade/corruption fixture;
        # only the final model request and ordinary history are asserted below.
        with psycopg.connect(app.env['FAULTLENS_DATABASE_DSN']) as conn:
            conn.execute("UPDATE turns SET tool_trajectory=jsonb_set(tool_trajectory,'{0,results}','[]'::jsonb) "
                         "WHERE conversation_id=%s", (original,))
    if case != 'same-turn':
        receiver = app.create() if case == 'foreign-conversation' else original
        assert app.send(receiver, 'Verify the mapping only if the observation is available.').status_code == 202
        app.replies = [mapping_reply, _answer()]
        assert supervised(app, ONCE + 'worker.main()').wait(timeout=25) == 0, app.log_text()
        assert app.history(receiver, 'succeeded')['messages'][-1]['content'] == 'Mapping reviewed.'
    request = app.calls[-2]['body']
    function = next(tool['function'] for tool in request['tools'] if tool['function']['name'] == TOOL)
    assert 'evidence_id' not in function['parameters']['properties']
    saw_observation = case not in {'transcript-off', 'foreign-conversation', 'incomplete-batch'}
    assert any(item['role'] == 'tool' for item in request['messages']) is saw_observation
    assert 'observation_proof' not in json.dumps(request) and 'trajectory_position' not in json.dumps(request)
    receipt = _tool_results(app.calls[-1]['body']['messages'])['mapping']
    if case in {'same-turn', 'earlier-report'}:
        assert receipt['status'] == 'saved' and receipt['mapping_status'] == 'verified'
    else:
        assert receipt == {'status': 'rejected', 'error_code': 'service_mapping_evidence_unavailable'}
    assert len(loki.calls) == 1 and len(app.calls) == (3 if case == 'same-turn' else 4) and not app.reply_overflow


@pytest.mark.parametrize('outcome', ['formal', 'rollback', 'malformed', 'mismatched'])
def test_native_mapping_snapshot_requires_its_formally_delivered_exact_archive(app: Harness, loki, outcome):
    import psycopg
    from test_turn_loki_queries import _report_reply

    app.env.update(FAULTLENS_LOKI_URL=loki.url, FAULTLENS_MAX_INPUT_TOKENS='8192',
                   FAULTLENS_MODEL_CONTEXT_TOKENS='8320', FAULTLENS_MAX_CONTEXT_BYTES='32768')
    loki.payload = {'status': 'success', 'data': ['api', 'checkout']}
    app.start()
    conversation = app.create()
    with psycopg.connect(app.env['FAULTLENS_DATABASE_DSN']) as conn:
        if outcome == 'rollback':
            conn.execute('''
                CREATE FUNCTION reject_snapshot_source_delivery() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN RAISE EXCEPTION 'fixture defers then rejects the report'; END $$;
                CREATE CONSTRAINT TRIGGER reject_snapshot_source_delivery AFTER UPDATE ON turns
                    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
                    WHEN (NEW.tool_trajectory IS NOT NULL AND NEW.result_type='report')
                    EXECUTE FUNCTION reject_snapshot_source_delivery();
            ''')
    proof_args = {'operation': 'label_values', 'label': 'app'}
    submitted = {**MAPPING, 'status': 'verified'}
    app.replies = [_batch(_call('discover', proof_args, 'loki_discover')),
                   _batch(_call('verify', submitted)), _report_reply()]
    accepted = app.send(conversation, 'Collect and verify the service label mapping')
    assert accepted.status_code == 202
    assert supervised(app, ONCE + 'worker.main()').wait(timeout=25) == 0, app.log_text()
    assert _tool_results(app.calls[-1]['body']['messages'])['verify']['mapping_status'] == 'verified'
    history = app.history(conversation)
    if outcome == 'rollback':
        assert history['turns'][-1]['status'] == 'interrupted'
    else:
        assert history['turns'][-1]['result_type'] == 'report'
    if outcome in {'malformed', 'mismatched'}:
        with psycopg.connect(app.env['FAULTLENS_DATABASE_DSN']) as conn:
            if outcome == 'malformed':
                conn.execute("UPDATE turns SET tool_trajectory=tool_trajectory #- '{0,results,0,observation_proof,matches}' "
                             "WHERE id=%s", (accepted.json()['id'],))
            else:
                conn.execute("UPDATE turns SET tool_trajectory=jsonb_set(tool_trajectory,'{0,results,0,content}',"
                             "to_jsonb('{\"status\":\"success\",\"completeness\":\"complete\"}'::text)) WHERE id=%s",
                             (accepted.json()['id'],))
    fresh = app.create()
    assert app.send(fresh, 'Answer from the new conversation baseline').status_code == 202
    app.replies = [_answer()]
    assert supervised(app, ONCE + 'worker.main()').wait(timeout=25) == 0, app.log_text()
    items = runtime_items(app.calls[-1]['body'], 'verified_service_mappings')
    if outcome == 'formal':
        mapping, = items[0]['data']
        assert (mapping['service'], mapping['query_identifier'], mapping['status']) == ('checkout', 'app', 'verified')
        assert 'evidence_id' not in mapping
    else:
        assert items == []
    assert app.history(fresh, 'succeeded')['messages'][-1]['content'] == 'Mapping reviewed.'
    assert len(loki.calls) == 1 and len(app.calls) == 4 and not app.reply_overflow


def test_native_upgraded_snapshot_does_not_render_legacy_evidence_ids(app: Harness, loki):
    import psycopg

    app.env.update(FAULTLENS_LOKI_URL=loki.url, FAULTLENS_MAX_INPUT_TOKENS='8192',
                   FAULTLENS_MODEL_CONTEXT_TOKENS='8320', FAULTLENS_MAX_CONTEXT_BYTES='32768')
    app.start()
    conversation = app.create()
    legacy_id = str(uuid4())
    snapshot = {'system_prompt': 'Frozen system instructions from an earlier deployment.', 'topology': [],
                'include_history_transcript': True, 'service_mappings': [{**MAPPING, 'status': 'verified',
                'connection_id': loki.url, 'scope': None, 'evidence_id': legacy_id}]}
    with psycopg.connect(app.env['FAULTLENS_DATABASE_DSN']) as conn:
        conn.execute('UPDATE conversations SET session_snapshot=%s WHERE id=%s',
                     (psycopg.types.json.Jsonb(snapshot), conversation))
    assert app.send(conversation, 'Use the frozen baseline').status_code == 202
    app.replies = [_answer()]
    assert supervised(app, ONCE + 'worker.main()').wait(timeout=25) == 0, app.log_text()
    assert app.history(conversation, 'succeeded')['messages'][-1]['content'] == 'Mapping reviewed.'
    request = app.calls[-1]['body']
    item, = runtime_items(request, 'verified_service_mappings')
    assert item['data'] == [{key: value for key, value in snapshot['service_mappings'][0].items() if key != 'evidence_id'}]
    assert legacy_id not in json.dumps(request) and len(app.calls) == 1 and not loki.calls
    with psycopg.connect(app.env['FAULTLENS_DATABASE_DSN']) as conn:
        assert conn.execute('SELECT session_snapshot FROM conversations WHERE id=%s', (conversation,)).fetchone() == (snapshot,)


@pytest.mark.parametrize('case', ['ordinary', 'masked-kind', 'older-masked-kind',
                                  'older-unsupported-text', 'normalized-unsupported-receipt',
                                  'older-token-truncated', 'older-unknown-truncation-reason'])
def test_claimed_context_read_delivers_current_page_without_archiving_legacy_report_prose(delivery_db, case):
    from faultlens.conversations import history
    from faultlens.harness import Sessions
    from faultlens.investigations import cleanup_reports
    from faultlens.persistence.postgres.conversation_repository import deliver_turn
    from faultlens.react_loop import AgentRunResult
    from psycopg.types.json import Jsonb

    source = 'A legacy report containing unique original prose.'
    own_report = 'The original message was read; no observation was performed.'
    conversation, _, origin = _seed_turn(delivery_db)
    deliver_turn(delivery_db, conversation, origin, [], AgentRunResult(AgentRunStatus.REPORT, report=source))
    source_id = str(history(delivery_db, conversation)['turns'][0]['assistant_message_id'])
    requests = []

    async def model(settings, messages, *, tools):
        settings.token_counter.estimate({'model': settings.model_name, 'messages': messages,
                                         'tools': tools, 'stream': True, 'thinking': {'type': settings.thinking},
                                         'max_tokens': settings.max_output_tokens, 'tool_choice': 'auto'})
        requests.append(messages)
        if len(requests) == 1:
            return _batch(_call('read', {'message_id': source_id, 'offset': 0}, 'read_context_message'))
        if len(requests) == 2:
            page = _tool_results(messages)['read']
            assert page['content'] == source
            assert page['kind'] == ('[REDACTED]' if case == 'masked-kind' else 'original_message')
            return {'choices': [{'finish_reason': 'stop', 'message': {'role': 'assistant', 'content': own_report}}]}
        return _answer()

    settings = dict(conversation=conversation, display_independent=True, archive_tool_history=True,
                    token_counter=load_tokenizer(os.environ['FAULTLENS_TEST_TOKENIZER_PATH']),
                    sensitive_fields=('kind',) if case == 'masked-kind' else (),
                    model_name='deepseek-flash', max_input_tokens=8192)

    async def conversation_run():
        hot = Sessions()
        first = _claim(delivery_db, model, **settings)
        assert (await run_turn(first, sessions=hot)).status is AgentRunStatus.REPORT
        expected = {'status': 'read' if case == 'ordinary' else 'unknown',
                    'archive_body_omitted': True, 'message_id': source_id}
        if case.startswith('older-') or case == 'normalized-unsupported-receipt':
            fixture = {'kind': '[REDACTED]', 'message_id': source_id, 'content': source}
            if case == 'older-unsupported-text':
                fixture['content'] = 'A documentation example uses <image> for an inline illustration.'
            if case in {'older-unsupported-text', 'normalized-unsupported-receipt'}:
                trusted_error = {'status': 'unknown', 'error_code': 'tool_result_text_unsupported'}
                expected = {**trusted_error, 'archive_body_omitted': True}
                if case == 'normalized-unsupported-receipt':
                    fixture = {**trusted_error, 'archive_body_omitted': True}
            if case in {'older-token-truncated', 'older-unknown-truncation-reason'}:
                fixture = {'status': 'unknown', 'truncated': True, 'body_preview': {'content': source},
                           'truncation_reason': 'tool_result_token_limit' if case == 'older-token-truncated' else 'unknown'}
                expected = {'status': 'unknown', 'archive_body_omitted': True, 'truncated': True}
                if case == 'older-token-truncated':
                    expected['truncation_reason'] = 'tool_result_token_limit'
            with delivery_db.connection() as conn:
                archive = conn.execute('SELECT tool_trajectory FROM turns WHERE id=%s', (first.turn_id,)).fetchone()['tool_trajectory']
                archive[0]['results'][0]['content'] = json.dumps(fixture)
                conn.execute('UPDATE turns SET tool_trajectory=%s WHERE id=%s', (Jsonb(archive), first.turn_id))
            hot = Sessions()
        still_available = _claim(delivery_db, model, **settings)
        assert (await run_turn(still_available, sessions=hot)).status is AgentRunStatus.NONE
        assert any(message['role'] == 'assistant' and message['content'] == source for message in requests[-1])
        assert sum(source in message['content'] for message in requests[-1] if isinstance(message['content'], str)) == 1
        archived = [json.loads(message['content']) for message in requests[-1] if message['role'] == 'tool']
        assert archived == [expected]
        cleanup_reports(delivery_db, retention_seconds=3600, max_bytes=0)
        cold = _claim(delivery_db, model, **settings)
        assert (await run_turn(cold, sessions=Sessions())).status is AgentRunStatus.NONE
        assert source not in json.dumps(requests[-1]) and own_report in json.dumps(requests[-1])
        assert [json.loads(message['content']) for message in requests[-1] if message['role'] == 'tool'] == archived

    asyncio.run(conversation_run())
    assert len(requests) == 4


@pytest.mark.parametrize('older_archive', [False, True], ids=['live-result', 'older-archive'])
def test_claimed_text_only_request_keeps_protocol_for_unsupported_log_text(delivery_db, loki, older_archive):
    from faultlens.model import build_request_payload
    from psycopg.types.json import Jsonb
    from test_turn_loki_queries import LOGS, _report_reply

    text = 'A documentation example uses <image> for an inline illustration.'
    loki.payload = {'status': 'success', 'data': {'resultType': 'streams', 'result': [
        {'stream': {'app': 'api'}, 'values': [['1700000000000000000', 'ordinary log notice' if older_archive else text]]},
    ]}}
    requests = []

    async def model(settings, messages, *, tools):
        settings.token_counter.estimate(build_request_payload(settings, messages, tools))
        requests.append(messages)
        if len(requests) == 1:
            return _batch(_call('log', LOGS, 'loki_query_logs'))
        return _report_reply() if len(requests) == 2 else _answer()

    settings = dict(display_independent=True, archive_tool_history=True, loki_url=loki.url, allow_egress=True,
                    token_counter=load_tokenizer(os.environ['FAULTLENS_TEST_TOKENIZER_PATH']), model_name='deepseek-flash')

    async def conversation_run():
        first = _claim(delivery_db, model, **settings)
        assert (await run_turn(first, sessions=Sessions())).status is AgentRunStatus.REPORT
        if older_archive:
            with delivery_db.connection() as conn:
                row = conn.execute('SELECT tool_trajectory FROM turns WHERE id=%s', (first.turn_id,)).fetchone()
                archive = row['tool_trajectory']
                member = archive[0]['results'][0]
                member['content'] = member['content'].replace('ordinary log notice', text)
                conn.execute('UPDATE turns SET tool_trajectory=%s WHERE id=%s', (Jsonb(archive), first.turn_id))
        followup = _claim(delivery_db, model, conversation=UUID(first.conversation_id), **settings)
        assert (await run_turn(followup, sessions=Sessions())).status is AgentRunStatus.NONE

    asyncio.run(conversation_run())
    for messages in (requests[-1:] if older_archive else requests[-2:]):
        call, = [m['tool_calls'][0] for m in messages if m.get('tool_calls')]
        result, = [m for m in messages if m['role'] == 'tool']
        assert result['tool_call_id'] == call['id']
        body = json.loads(result['content'])
        assert body['status'] == 'unknown' and body['error_code'] == 'tool_result_text_unsupported'
        assert text not in result['content'] and 'data' not in body
    assert len(requests) == 3 and len(loki.calls) == 1


@pytest.mark.parametrize('bad_arguments', ['{} malformed', r'{"query":"\ud800"}'], ids=['malformed', 'non-utf8'])
def test_claimed_archive_rejects_a_malformed_batch_and_locally_omits_deep_body(delivery_db, loki, bad_arguments):
    from faultlens.model import build_request_payload
    from psycopg.types.json import Jsonb
    from test_turn_loki_queries import LOGS, _report_reply

    requests = []

    async def model(settings, messages, *, tools):
        settings.token_counter.estimate(build_request_payload(settings, messages, tools))
        requests.append(messages)
        if len(requests) <= 3:
            return _batch(_call(f'log-{len(requests)}', LOGS, 'loki_query_logs'))
        return _report_reply() if len(requests) == 4 else _answer()

    settings = dict(display_independent=True, archive_tool_history=True, loki_url=loki.url, allow_egress=True,
                    token_counter=load_tokenizer(os.environ['FAULTLENS_TEST_TOKENIZER_PATH']), model_name='deepseek-flash')

    async def conversation_run():
        first = _claim(delivery_db, model, **settings)
        assert (await run_turn(first, sessions=Sessions())).status is AgentRunStatus.REPORT
        with delivery_db.connection() as conn:
            archive = conn.execute('SELECT tool_trajectory FROM turns WHERE id=%s', (first.turn_id,)).fetchone()['tool_trajectory']
            archive[0]['tool_calls'][0]['function']['arguments'] = bad_arguments
            # A rejected record must not suppress valid, lower-position siblings.
            archive[0]['step_seq'] = 100
            archive[0]['results'][0]['step_seq'] = 101
            # A valid older archive body can exceed policy depth after the replay-envelope layers.
            deep = 'past payload with extra nesting'
            for _ in range(31):
                deep = [deep]
            archive[1]['results'][0]['content'] = json.dumps({'status': 'success', 'data': deep})
            conn.execute('UPDATE turns SET tool_trajectory=%s WHERE id=%s', (Jsonb(archive), first.turn_id))
        followup = _claim(delivery_db, model, conversation=UUID(first.conversation_id), **settings)
        assert (await run_turn(followup, sessions=Sessions())).status is AgentRunStatus.NONE

    asyncio.run(conversation_run())
    request = requests[-1]
    calls = [m['tool_calls'][0]['id'] for m in request if m.get('tool_calls')]
    results = _tool_results(request)
    assert calls == ['history-1-3', 'history-1-5'] and list(results) == calls
    assert results[calls[0]] == {'status': 'unknown', 'error_code': 'tool_result_policy_unavailable'}
    assert results[calls[1]]['status'] == 'success'
    assert 'past payload with extra nesting' not in json.dumps(request)
    assert len(requests) == 5 and len(loki.calls) == 3


def test_mapping_only_turn_saves_a_candidate_without_creating_investigation(delivery_db):
    receipts = []

    async def model(_settings, messages, *, tools):
        if messages[-1]["role"] == "user":
            assert TOOL in {definition["function"]["name"] for definition in tools}
            return _batch(_call("candidate", MAPPING))
        receipts.append(_tool_results(messages)["candidate"])
        return _answer()

    turn = _claim(delivery_db, model)
    result = asyncio.run(run_turn(turn))
    assert result.status is AgentRunStatus.NONE
    receipt, = receipts
    assert receipt == {"status": "saved", "mapping_id": receipt["mapping_id"], "mapping_status": "candidate",
                       "scope": "unknown", "scope_uncertainty": "unknown; not inferred"}
    UUID(receipt["mapping_id"])


def test_mapping_only_never_enters_investigation_handoff_at_round_limit(delivery_db):
    from faultlens.react_loop import MAX_MODEL_TURNS

    calls = []

    async def model(_settings, messages, *, tools):
        calls.append(tools)
        if len(calls) < MAX_MODEL_TURNS:
            return _batch(_call(f"mapping-{len(calls)}", MAPPING))
        assert len(calls) == MAX_MODEL_TURNS and tools == []
        return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": ""}}]}

    turn = _claim(delivery_db, model)
    result = asyncio.run(run_turn(turn))
    assert result.status is AgentRunStatus.FAILED and result.error_code == "invalid_model_response"
    assert len(calls) == MAX_MODEL_TURNS and running_investigation_context(delivery_db, UUID(turn.conversation_id)) is None


@pytest.mark.parametrize("malformed", ['{not-json', '[]', '{"status":"not-valid"}', '{"nul":"\\u0000"}'])
def test_bad_mapping_input_delivers_safe_rejection_and_valid_sibling(delivery_db, malformed):
    receipts = []

    async def model(_settings, messages, *, tools):
        if messages[-1]["role"] == "user":
            bad = _call("bad", {})
            bad["function"]["arguments"] = malformed
            return _batch(bad, _call("good", MAPPING))
        receipts.extend(_tool_results(messages).items())
        return _answer()

    assert asyncio.run(run_turn(_claim(delivery_db, model))).status is AgentRunStatus.NONE
    assert [call for call, _ in receipts] == ["bad", "good"]
    assert receipts[0][1] == {"status": "rejected", "error_code": "invalid_service_mapping_arguments"}
    assert receipts[1][1]["status"] == "saved"


def test_mapping_connection_is_not_inferred_from_configured_sibling_source(delivery_db):
    receipts = []

    async def model(_settings, messages, *, tools):
        if messages[-1]["role"] == "user":
            return _batch(_call("wrong", {**MAPPING, "source": "tempo"}), _call("right", MAPPING))
        receipts.append(_tool_results(messages))
        return _answer()

    assert asyncio.run(run_turn(_claim(delivery_db, model))).status is AgentRunStatus.NONE
    receipt, = receipts
    assert receipt["wrong"] == {"status": "rejected", "error_code": "service_mapping_source_unavailable"}
    assert receipt["right"]["status"] == "saved"


@pytest.mark.parametrize("source", ["loki", "tempo"])
def test_earlier_round_of_current_turn_proves_exact_identifier_and_mixed_batch_still_reports(delivery_db, loki, tempo, source):
    requests, received = [], []
    if source == "loki":
        loki.payload = {"status": "success", "data": ["checkout"]}
        observation = _call("proof", {"operation": "label_values", "label": "app"}, "loki_discover")
        expected = "app"
    else:
        tempo.trace_payload = {"batches": [{"scopeSpans": [{"spans": [{"spanId": "observed-private-span"}]}]}]}
        observation = _call("proof", {"trace_id": "trace-1"}, "tempo_read_trace")
        expected = "trace-1"

    async def model(_settings, messages, *, tools):
        requests.append(messages)
        if len(requests) == 1:
            return _batch(observation, _call("candidate", MAPPING))
        if len(requests) == 2:
            proof = _tool_results(messages)["proof"]
            assert proof["completeness"] == "complete"
            assertion = {**MAPPING, "source": source, "status": "verified", "evidence_id": proof["evidence_ids"][0],
                         "query_identifier": expected}
            return _batch(_call("wrong", {**assertion, "query_identifier": expected + "-extra"}), _call("verified", assertion))
        assert len(requests) == 3
        received.append(_tool_results(messages))
        return _answer()

    turn = _claim(delivery_db, model, allow_egress=True, loki_url=loki.url, tempo_url=tempo.url)
    assert asyncio.run(run_turn(turn)).status is AgentRunStatus.REPORT
    receipts, = received
    assert receipts["candidate"]["status"] == "saved"
    assert receipts["wrong"] == {"status": "rejected", "error_code": "service_mapping_evidence_unavailable"}
    assert receipts["verified"]["mapping_status"] == "verified"
    assert len(loki.calls) + len(tempo.calls) == 1
    investigation_id = _row(delivery_db, "SELECT investigation_id FROM turns WHERE id=%s", (turn.turn_id,))["investigation_id"]
    assert investigation_view(delivery_db, investigation_id)["status"] == "completed"


def test_prometheus_label_values_snapshot_matches_the_exact_label(delivery_db):
    evidence_id = str(uuid4())
    connection = "https://prometheus.invalid"
    calls, receipts = [], []

    async def model(_settings, messages, *, tools):
        calls.append(tools)
        if len(calls) == 1:
            return _batch(_call("control", MAPPING))
        if len(calls) == 2:
            assertion = {**MAPPING, "source": "prometheus", "status": "verified", "evidence_id": evidence_id}
            return _batch(_call("wrong", {**assertion, "query_identifier": "app-extra"}), _call("exact", assertion))
        assert len(calls) == 3
        receipts.append(_tool_results(messages))
        return _answer()

    turn = _claim(delivery_db, model, prometheus_url=connection, prometheus_username=None,
                  prometheus_password=None, prometheus_bearer_token=None, prometheus_timeout=1,
                  prometheus_max_response=2048, prometheus_max_points=10)
    with delivery_db.connection() as conn:
        conn.execute("INSERT INTO turn_evidence(id,conversation_id,turn_id,model_turn,call_id,source,target,connection_id,"
                     "completeness,value,acquisition_succeeded) "
                     "VALUES (%s,%s,%s,1,'prior-discovery','prometheus','label_values:app',%s,'complete','{}',true)",
                     (evidence_id, turn.conversation_id, turn.turn_id, connection))
    assert asyncio.run(run_turn(turn)).status is AgentRunStatus.NONE
    result, = receipts
    assert result["wrong"] == {"status": "rejected", "error_code": "service_mapping_evidence_unavailable"}
    assert result["exact"]["mapping_status"] == "verified"


def test_mapping_only_can_use_prior_successful_formal_link_without_closing_investigation(delivery_db, loki):
    loki.payload = {"status": "success", "data": ["checkout"]}
    evidence_ids, receipts = [], []
    question = "Which environment?"

    async def collect_then_ask(_settings, messages, *, tools):
        if messages[-1]["role"] == "user":
            return _batch(_call("proof", {"operation": "label_values", "label": "app"}, "loki_discover"))
        evidence_ids.extend(_tool_results(messages)["proof"]["evidence_ids"])
        return _batch(_call("question", {"question": question, "missing_information_significance": "Scope"}, "ask_user"))

    initial = _claim(delivery_db, collect_then_ask, allow_egress=True, loki_url=loki.url)
    question_result = asyncio.run(run_turn(initial))
    assert question_result.status is AgentRunStatus.HANDOFF and question_result.question_receipt["question"] == question
    conversation = UUID(initial.conversation_id)
    investigation = running_investigation_context(delivery_db, conversation)
    assert investigation is not None
    evidence_id, = evidence_ids

    async def map_then_finish(_settings, messages, *, tools):
        if messages[-1]["role"] == "user":
            return _batch(_call("mapping", {**MAPPING, "status": "verified", "evidence_id": evidence_id}))
        receipts.append(_tool_results(messages)["mapping"])
        return _answer()

    continuation = _claim(delivery_db, map_then_finish, conversation=conversation, loki_url=loki.url)
    assert asyncio.run(run_turn(continuation)).status is AgentRunStatus.NONE
    assert [receipt["mapping_status"] for receipt in receipts] == ["verified"]
    assert running_investigation_context(delivery_db, conversation) == investigation
    assert [str(turn["id"]) for turn in investigation_view(delivery_db, investigation)["turns"]] == [initial.turn_id]
    cleanup_evidence(delivery_db, retention_seconds=3600, max_bytes=0)

    async def use_history(_settings, messages, *, tools):
        if messages[-1]["role"] == "user":
            historical, = runtime_items({"messages": messages}, "verified_service_mappings")
            entry, = historical["data"]
            assert entry["query_identifier"] == "app" and entry["evidence_id"] == evidence_id
            return _batch(_call("mapping", {**MAPPING, "status": "verified", "evidence_id": entry["evidence_id"]}))
        assert _tool_results(messages)["mapping"] == {"status": "rejected", "error_code": "service_mapping_evidence_unavailable"}
        return _answer()

    assert asyncio.run(run_turn(_claim(delivery_db, use_history, conversation=conversation, loki_url=loki.url))).status is AgentRunStatus.NONE
    assert len(loki.calls) == 1


@pytest.mark.parametrize("scope", ["same", "stale", "other"])
def test_production_keeps_prior_saved_observation_scope_without_exposing_the_group(
    delivery_db, loki, scope,
):
    tokenizer = load_tokenizer(os.environ["FAULTLENS_TEST_TOKENIZER_PATH"])
    loki.payload = {"status": "success", "data": ["checkout"]}
    proof_ids = []

    async def collect(_settings, messages, *, tools):
        tool_results = _tool_results(messages)
        if not tool_results:
            return _batch(_call("proof", {"operation": "label_values", "label": "app"}, "loki_discover"))
        proof_ids.extend(tool_results["proof"]["evidence_ids"])
        return _batch(_call("ask", {"question": "Which environment?", "missing_information_significance": "Scope"},
                            "ask_user"))

    sessions = Sessions()
    origin = _claim(delivery_db, collect, loki_url=loki.url, allow_egress=True, display_independent=True)
    assert asyncio.run(run_turn(origin, sessions=sessions)).status is AgentRunStatus.HANDOFF
    prior_id, = proof_ids
    conversation = UUID(origin.conversation_id)
    prior_group = running_investigation_context(delivery_db, conversation)
    assert prior_group is not None
    if scope == "other":
        from faultlens.investigations import cancel

        assert cancel(delivery_db, prior_group)["status"] == "cancelled"

        async def question(_settings, messages, *, tools):
            return _batch(_call("new-question", {"question": "Which endpoint?",
                                                "missing_information_significance": "Scope"}, "ask_user"))

        another = _claim(delivery_db, question, conversation=conversation, loki_url=loki.url, display_independent=True)
        assert asyncio.run(run_turn(another, sessions=sessions)).status is AgentRunStatus.HANDOFF
        assert running_investigation_context(delivery_db, conversation) != prior_group

    requests, receipts = [], []

    async def observe(_settings, messages, *, tools):
        requests.append(messages)
        if len(requests) == 1:
            wire = json.dumps(messages)
            assert str(prior_group) not in wire and prior_id not in wire
            assert not runtime_items({"messages": messages}, "running_investigation")
            if scope == "stale":
                with delivery_db.connection() as conn:
                    conn.execute("UPDATE conversations SET active_investigation_id=NULL WHERE id=%s", (conversation,))
            return _batch(_call("fresh", {"operation": "label_values", "label": "app"}, "loki_discover"))
        results = _tool_results(messages)
        if len(requests) == 2:
            own_id, = results["fresh"]["evidence_ids"]
            return _batch(
                _call("read-prior", {"evidence_id": prior_id}, "loki_read_evidence"),
                _call("map-prior", {**MAPPING, "status": "verified", "evidence_id": prior_id}),
                _call("map-own", {**MAPPING, "status": "verified", "evidence_id": own_id}),
            )
        assert len(requests) == 3
        receipts.append(results)
        return _answer()

    follow_up = _claim(delivery_db, observe, conversation=conversation, loki_url=loki.url, allow_egress=True,
                       display_independent=True, token_counter=tokenizer, model_name="deepseek-flash")
    assert asyncio.run(run_turn(follow_up, sessions=sessions)).status is AgentRunStatus.REPORT
    results, = receipts
    assert results["map-own"]["mapping_status"] == "verified"
    assert len(loki.calls) == 2  # The two fresh discoveries only; saved reads never requery.
    if scope == "same":
        assert results["read-prior"]["status"] == "success"
        assert results["map-prior"]["mapping_status"] == "verified"
    else:
        assert results["read-prior"]["status"] == "unavailable"
        assert results["map-prior"] == {"status": "rejected", "error_code": "service_mapping_evidence_unavailable"}


@pytest.mark.parametrize("disposition", ["repeat-saved", "repeat-rejected", "changed-input", "changed-order", "rollback"])
def test_logical_mapping_call_settles_once_even_without_wal_or_delivery(delivery_db, disposition):
    receipts = []
    request = {**MAPPING, "service": " "} if disposition == "repeat-rejected" else MAPPING
    shift_position = False

    async def model(_settings, messages, *, tools):
        if messages[-1]["role"] == "user":
            if shift_position:
                read = _call("read", {"message_id": str(uuid4()), "offset": 0}, "read_context_message")
                return _batch(read, _call("same", request))
            return _batch(_call("same", request))
        receipts.append(_tool_results(messages)["same"])
        return _answer()

    class InterruptedDelivery:
        async def deliver(self, *args, **kwargs):
            raise RuntimeError("delivery interrupted")

    async def lose_wal(_event):
        raise RuntimeError("WAL unavailable")

    turn = _claim(delivery_db, model)
    if disposition == "rollback":
        # Fail the receipt INSERT after the executor attempted the append.
        with delivery_db.connection() as conn:
            conn.execute("ALTER TABLE turn_service_mapping_receipts ADD CHECK (call_id <> 'same')")
        assert asyncio.run(run_turn(turn)).error_code == "turn_execution_failed"
        with delivery_db.connection() as conn:
            assert list_mappings(conn, connection_id=LOKI, scope=None) == []
        return

    with pytest.raises(RuntimeError, match="delivery interrupted"):
        asyncio.run(run_turn(replace(turn, delivery=InterruptedDelivery(), tool_wal=lose_wal)))
    replay = replace(turn, tool_wal=lose_wal)
    if disposition in {"changed-input", "changed-order"}:
        if disposition == "changed-input":
            request = {**MAPPING, "query_identifier": "changed"}
        else:
            shift_position = True
        assert asyncio.run(run_turn(replay)).error_code == "turn_execution_failed"
        assert len(receipts) == 1
    else:
        # Object key ordering is not a new call.
        request = dict(reversed(list(request.items())))
        assert asyncio.run(run_turn(replay)).status is AgentRunStatus.NONE
        assert len(receipts) == 2 and receipts[0] == receipts[1]
    with delivery_db.connection() as conn:
        versions = list_mappings(conn, connection_id=LOKI, scope=None)
    if disposition == "repeat-rejected":
        assert versions == [] and receipts[0]["status"] == "rejected"
    else:
        assert len(versions) == 1 and str(versions[0]["id"]) == receipts[0]["mapping_id"]


@pytest.mark.parametrize("condition", ["missing", "same-round", "partial", "empty", "expired", "retired", "connection", "other-source"])
def test_ineligible_observation_cannot_prove_verified_or_explicit_candidate(delivery_db, loki, tempo, condition):
    loki.payload = {"status": "success", "data": [] if condition == "empty" else ["checkout"],
                    "warnings": ["partial"] if condition == "partial" else []}
    receipts = []
    # Seed a complete snapshot in the *same* round for the same-round case: the
    # scripted model knows its identifier, but it is still too early to use it.
    evidence_id = str(uuid4()) if condition in {"missing", "same-round"} else None

    async def model(_settings, messages, *, tools):
        nonlocal evidence_id
        if messages[-1]["role"] == "user":
            if condition in {"missing", "same-round"}:
                return mapping_batch()
            return _batch(_call("proof", {"operation": "label_values", "label": "app"}, "loki_discover"))
        results = _tool_results(messages)
        if "verified" in results:
            receipts.extend(results[key] for key in ("verified", "candidate"))
            return _answer()
        evidence_id, = results["proof"]["evidence_ids"]
        if condition == "retired":
            cleanup_evidence(delivery_db, retention_seconds=3600, max_bytes=0)
        if condition in {"expired", "connection"}:
            field, expression = ("executed_at", "clock_timestamp()-interval '2 hours'") if condition == "expired" else (
                "connection_id", "'https://previous.invalid'",
            )
            with delivery_db.connection() as conn:
                conn.execute(f"UPDATE turn_evidence SET {field}={expression} WHERE id=%s", (evidence_id,))
        return mapping_batch()

    def mapping_batch():
        claim = {**MAPPING, "evidence_id": evidence_id, "source": "tempo" if condition == "other-source" else "loki"}
        return _batch(_call("verified", {**claim, "status": "verified"}), _call("candidate", claim))

    turn = _claim(delivery_db, model, allow_egress=True, loki_url=loki.url, tempo_url=tempo.url,
                  evidence_retention_seconds=3600)
    if condition == "same-round":
        with delivery_db.connection() as conn:
            conn.execute("INSERT INTO turn_evidence(id,conversation_id,turn_id,model_turn,call_id,source,target,connection_id,"
                         "completeness,value,acquisition_succeeded) "
                         "VALUES (%s,%s,%s,1,'unseen','loki','label_values:app',%s,'complete','{}',true)",
                         (evidence_id, turn.conversation_id, turn.turn_id, loki.url))
    result = asyncio.run(run_turn(turn))
    assert result.status is (AgentRunStatus.NONE if condition in {"missing", "same-round"} else AgentRunStatus.REPORT)
    assert receipts == [{"status": "rejected", "error_code": "service_mapping_evidence_unavailable"}] * 2
    assert len(loki.calls) == (0 if condition in {"missing", "same-round"} else 1)
    assert not tempo.calls


@pytest.mark.parametrize("wire_arguments", ["{broken-input", "{broken-input\ud800", '{"":"broken-input"}',
                                           '{"duplicate":"broken-input","duplicate":"other"}',
                                           '{"<bad>":"broken-input"}'])
def test_only_canonical_mapping_defers_bad_wire_arguments(delivery_db, monkeypatch, wire_arguments):
    bad = _call("bad", {})
    bad["function"]["arguments"] = "deferred-bad-argument-placeholder"
    replies = iter([
        stream_reply(_batch(bad, _call("good", {**MAPPING, "uncertainty": "private assertion"})))
        .replace(b"deferred-bad-argument-placeholder", json.dumps(wire_arguments)[1:-1].encode("ascii")),
        stream_reply(_answer()),
    ])
    requests = []

    def upstream(request):
        requests.append(json.loads(request.content))
        return httpx.Response(200, headers={"content-type": "text/event-stream"},
                              stream=httpx.ByteStream(next(replies)))

    original = httpx.AsyncClient
    monkeypatch.setattr(httpx, "AsyncClient", lambda **opts: original(transport=httpx.MockTransport(upstream), **opts))
    tokenizer = load_tokenizer(os.environ.get(
        "FAULTLENS_TEST_TOKENIZER_PATH", str(Path(__file__).resolve().parents[1] / ".local" / "deepseek-v41"),
    ))
    turn = _claim(delivery_db, complete_conversation, allow_egress=True, model_name="deepseek-flash",
                  token_counter=tokenizer, model_url="https://model.invalid/chat/completions",
                  model_timeout=1, max_response=16_384, model_context_tokens=8320,
                  sensitive_secrets=("private assertion",))
    assert asyncio.run(run_turn(turn)).status is AgentRunStatus.NONE
    assert len(requests) == 2
    results = _tool_results(requests[-1]["messages"])
    assert results["bad"] == {"status": "rejected", "error_code": "invalid_service_mapping_arguments"}
    assert results["good"]["status"] == "saved"
    assert "broken-input" not in json.dumps(requests[-1])
    assert "private assertion" not in json.dumps(requests[-1])
    with delivery_db.connection() as conn:
        version, = list_mappings(conn, connection_id=LOKI, scope=None)
    assert version["uncertainty"] == "[REDACTED]"


def test_malformed_mapping_with_unprocessable_sensitive_field_fails_closed(delivery_db):
    requests = []

    async def model(_settings, messages, *, tools):
        requests.append(messages)
        bad = _call("bad", {})
        bad["function"]["arguments"] = '{"private_field":"malformed'
        return _batch(bad, _call("good", MAPPING))

    turn = _claim(delivery_db, model, sensitive_fields=("private_field",))
    result = asyncio.run(run_turn(turn))
    assert result.status is AgentRunStatus.FAILED and result.error_code == "sensitive_processing_failed"
    assert len(requests) == 1
    with delivery_db.connection() as conn:
        assert list_mappings(conn, connection_id=LOKI, scope=None) == []


@pytest.mark.parametrize("restriction", ["unlinked", "audit-only", "other-conversation", "unattested", "legacy"])
def test_prior_observation_must_be_successfully_delivered_in_the_selected_investigation(delivery_db, restriction):
    async def ask(_settings, messages, *, tools):
        return _batch(_call("question", {"question": "Which environment?", "missing_information_significance": "Scope"},
                            "ask_user"))

    initial = _claim(delivery_db, ask)
    assert asyncio.run(run_turn(initial)).status is AgentRunStatus.HANDOFF
    conversation = UUID(initial.conversation_id)
    selected = running_investigation_context(delivery_db, conversation)
    proof_conversation, _, proof_turn = _seed_turn(delivery_db, None if restriction == "other-conversation" else conversation)
    evidence_id = str(uuid4())
    with delivery_db.connection() as conn:
        assistant = uuid4()
        conn.execute("INSERT INTO messages(id,conversation_id,role,content,seq) "
                     "SELECT %s,id,'assistant','formal fixture',next_seq FROM conversations WHERE id=%s",
                     (assistant, proof_conversation))
        conn.execute("UPDATE conversations SET next_seq=next_seq+1 WHERE id=%s", (proof_conversation,))
        conn.execute("UPDATE turns SET status='succeeded',assistant_message_id=%s,response='{}',model_turn=2 WHERE id=%s",
                     (assistant, proof_turn))
        if restriction in {"audit-only", "unattested"}:
            conn.execute("INSERT INTO investigation_turns(investigation_id,turn_id,conversation_id,result_type) "
                         "VALUES (%s,%s,%s,%s)", (selected, proof_turn, proof_conversation,
                                                  "failed" if restriction == "audit-only" else "handoff"))
        if restriction == "legacy":
            legacy_call = uuid4()
            conn.execute("INSERT INTO investigation_tool_calls(id,investigation_id,call_id,tool_name,arguments,status,result) "
                         "VALUES (%s,%s,'proof','loki_discover','{}','succeeded','{\"status\":\"success\"}')",
                         (legacy_call, selected))
            conn.execute("INSERT INTO investigation_evidence(id,investigation_id,tool_call_id,source,target,connection_id,"
                         "completeness,value) VALUES (%s,%s,%s,'loki','label_values:app',%s,'complete','{}')",
                         (evidence_id, selected, legacy_call, LOKI))
        else:
            conn.execute("INSERT INTO turn_evidence(id,conversation_id,turn_id,model_turn,call_id,source,target,connection_id,"
                         "completeness,value,acquisition_succeeded) "
                         "VALUES (%s,%s,%s,1,'proof','loki','label_values:app',%s,'complete','{}',%s)",
                         (evidence_id, proof_conversation, proof_turn, LOKI,
                          None if restriction == "unattested" else True))
    receipts = []

    async def map_then_finish(_settings, messages, *, tools):
        if messages[-1]["role"] == "user":
            return _batch(_call("mapping", {**MAPPING, "status": "verified", "evidence_id": evidence_id}))
        receipts.append(_tool_results(messages)["mapping"])
        return _answer()

    assert asyncio.run(run_turn(_claim(delivery_db, map_then_finish, conversation=conversation))).status is AgentRunStatus.NONE
    assert receipts == [{"status": "rejected", "error_code": "service_mapping_evidence_unavailable"}]
    assert running_investigation_context(delivery_db, conversation) == selected


@pytest.mark.parametrize("loss", ["attempt", "selection"])
def test_mapping_refuses_when_the_original_claim_or_selection_changes_before_settlement(delivery_db, loss):
    async def ask(_settings, messages, *, tools):
        return _batch(_call("question", {"question": "Which environment?", "missing_information_significance": "Scope"},
                            "ask_user"))

    initial = _claim(delivery_db, ask)
    assert asyncio.run(run_turn(initial)).status is AgentRunStatus.HANDOFF
    conversation = UUID(initial.conversation_id)

    async def first_round(_settings, messages, *, tools):
        assert messages[-1]["role"] == "user"
        return _batch(_call("mapping", MAPPING))

    turn = _claim(delivery_db, first_round, conversation=conversation)

    async def change_after_admission(event):
        # Let the Harness and Tool Pipeline admit the call; replace the selected
        # Investigation or exact attempt before its own final locked admission.
        if event.kind.value != "running":
            return
        with delivery_db.connection() as conn:
            if loss == "selection":
                conn.execute("UPDATE investigations SET status='cancelled' WHERE conversation_id=%s", (conversation,))
            else:
                conn.execute("UPDATE turns SET attempt_id=%s WHERE id=%s", (uuid4(), turn.turn_id))

    assert asyncio.run(run_turn(replace(turn, tool_wal=change_after_admission))).error_code == "turn_execution_failed"
    with delivery_db.connection() as conn:
        assert list_mappings(conn, connection_id=LOKI, scope=None) == []
