import json
import time
from pathlib import Path
from uuid import uuid4

import pytest

from test_conversation_http import Harness, app


def reply(name, **args):
    return {'choices': [{'finish_reason': 'tool_calls', 'message': {'role': 'assistant', 'content': None, 'tool_calls': [
        {'id': 'call-' + name, 'type': 'function', 'function': {'name': name, 'arguments': json.dumps(args)}}]}}]}


@pytest.mark.parametrize('ranking', [['frontend'], None], ids=['ranked', 'omitted'])
def test_blind_worker(app: Harness, tmp_path: Path, ranking):
    case = tmp_path / 'PRIVATE_PATH_SENTINEL'
    case.mkdir()
    cid = 're2-ob-' + '1' * 32
    (case / 'task.json').write_text(json.dumps({'case_id': cid, 'dataset': 're2-ob', 'schema_version': 1,
        'system': 'Online Boutique', 'inject_time': 1700000000, 'standard_window': {'start': 1699999400, 'end': 1700000600}, 'files': {}}))
    app.replies = [reply('describe_case'), reply('search_logs'), reply('submit_report', coverage='仅案例描述', certainty='inconclusive', conclusion='无法确定', evidence=[], alternatives=['未知'], gaps=['缺日志'], recommendations=['补充日志'], risks=['未验证'], recovery_status='未知', **({} if ranking is None else {'service_ranking': ranking}))]
    app.env.update(FAULTLENS_MAX_INPUT_TOKENS='8192', FAULTLENS_MODEL_CONTEXT_TOKENS='8320', FAULTLENS_MAX_CONTEXT_BYTES='32768', FAULTLENS_MAX_RESPONSE_BYTES='32768')
    app.start()
    result = app.client.post('/api/investigations', json={'submission_id': str(uuid4()), 'question': 'PRIVATE_ANSWER_SENTINEL'})
    assert result.status_code == 202
    iid = result.json()['id']
    split = tmp_path / 'split.private.json'
    split.write_text(json.dumps({'splits': {'development': [cid], 'validation': [], 'test': []}}))
    app.env.update(FAULTLENS_RCAEVAL_INVESTIGATION=iid, FAULTLENS_RCAEVAL_CASE=str(case), FAULTLENS_RCAEVAL_ID=cid, FAULTLENS_RCAEVAL_SPLIT=str(split))
    app.worker()
    url = '/api/investigations/' + iid
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        detail = app.client.get(url).json()
        if detail['status'] not in ('queued', 'running'):
            break
        time.sleep(.05)
    assert app.calls, str(detail) + app.log_text()
    for call in app.calls:
        assert {t['function']['name'] for t in call['body']['tools']} == {'describe_case', 'list_metrics', 'get_metric', 'search_logs', 'trace_summary', 'call_graph', 'submit_report'}
        assert 'PRIVATE_' not in json.dumps(call['body'])
    assert detail['status'] == 'completed_inconclusive', detail
    assert 'unavailable' in json.dumps(app.calls[2]['body']['messages'])
    assert 'rcaeval' in app.client.get(url + '/evidence').text
    from faultlens.rcaeval_run import official_prediction_row
    assert len(app.calls) == 3 and not app.reply_overflow
    assert ('service_ranking' in detail['report']) == (ranking is not None)
    expected = {'case_id': cid, 'ranks': ranking or []}
    assert official_prediction_row(cid, detail['report']) == expected
    import psycopg
    with psycopg.connect(app.env['FAULTLENS_DATABASE_DSN']) as conn:
        prediction = conn.execute('SELECT case_id,prediction FROM rcaeval_predictions WHERE investigation_id=%s', (iid,)).fetchone()
    assert prediction == (cid, expected)
