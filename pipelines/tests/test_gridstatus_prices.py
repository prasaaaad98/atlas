"""Real provider fixtures and mutations protect daily price identity/completeness."""
import json
from datetime import date
from pathlib import Path

import pytest

from atlas_pipelines.sources.gridstatus.prices import contracts, parse_day, day_bounds

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = ROOT / 'local_only/gridstatus/20261130T135847Z'


def payload(market):
    path = FIXTURES / f'datasets__{contracts()[market]["dataset"]}__query.json'
    if not path.exists():
        pytest.skip('owner-fetched local Grid Status fixture absent')
    return json.loads(path.read_bytes())


@pytest.mark.parametrize('market', ['ercot', 'pjm'])
def test_real_day(market):
    obj = payload(market)
    df = parse_day(json.dumps(obj).encode(), contracts()[market], date(2026, 11, 23), 'raw.json')
    assert df.height == 24
    assert df['price'].to_list() == [r[contracts()[market]['price_column']] for r in obj['data']]
    assert df['currency'].unique().to_list() == ['USD']


@pytest.mark.parametrize('fault', ['missing', 'duplicate', 'wrong_hub', 'wrong_id', 'wrong_market', 'nan', 'naive', 'short_interval', 'pagination'])
def test_rejects_bad_day(fault):
    obj = payload('pjm')
    row = obj['data'][0]
    if fault == 'missing': obj['data'].pop()
    elif fault == 'duplicate': obj['data'][1] = dict(row)
    elif fault == 'wrong_hub': row['location'] = 'incorrect'
    elif fault == 'wrong_id': row['location_id'] = -1
    elif fault == 'wrong_market': row['market'] = 'REAL_TIME_HOURLY'
    elif fault == 'nan': row['lmp'] = None
    elif fault == 'naive': row['interval_start_utc'] = row['interval_start_utc'][:19]
    elif fault == 'short_interval': row['interval_end_utc'] = row['interval_start_utc']
    elif fault == 'pagination': obj['meta']['hasNextPage'] = True
    with pytest.raises(ValueError):
        parse_day(json.dumps(obj).encode(), contracts()['pjm'], date(2026, 11, 23), 'raw.json')


@pytest.mark.parametrize('tz', ['America/Chicago', 'America/New_York'])
@pytest.mark.parametrize('day,hours', [(date(2025,3,9),23),(date(2025,11,2),25)])
def test_dst_bounds(tz,day,hours):
    start,end=day_bounds(day,tz)
    assert (end-start).total_seconds()==hours*3600


def test_month_split_and_missing_day():
    from atlas_pipelines.defs.gridstatus_prices import daily_frames
    obj=payload('pjm')
    frames=daily_frames(json.dumps(obj).encode(),contracts()['pjm'],date(2026,11,23),date(2026,11,24),'raw.json')
    assert len(frames)==1 and frames[0].height==24
    with pytest.raises(ValueError):
        daily_frames(json.dumps(obj).encode(),contracts()['pjm'],date(2026,11,23),date(2026,11,25),'raw.json')


def test_real_prices_simulate_in_usd():
    from atlas_pipelines.sim.run import run_day
    from atlas_pipelines.defs.sim_entsoe import representative_specs
    day=date(2026,11,23)
    for market in ('ercot','pjm'):
        prices=parse_day(json.dumps(payload(market)).encode(),contracts()[market],day,'raw.json')
        dispatch,daily,checks=run_day(prices,prices,representative_specs(),'perfect',day,24,['fixture'])
        assert all(c.passed for c in checks if c.severity=='blocking')
        assert daily.height==3 and daily['currency'].unique().to_list()==['USD']
        assert dispatch.height==72


def test_conflicting_credentials_fail(monkeypatch):
    from atlas_pipelines.sources.gridstatus.client import credential
    monkeypatch.setenv('GRID_STATUS','one')
    monkeypatch.setenv('GRIDSTATUS_API_KEY','two')
    with pytest.raises(ValueError): credential()


@pytest.mark.parametrize('market',['ercot','pjm'])
def test_real_spring_dst(market):
    c=contracts()[market]
    path=ROOT/'local_only/gridstatus/20261130T180952Z'/f'datasets__{c["dataset"]}__query.json'
    if not path.exists():pytest.skip('owner-fetched spring DST fixture absent')
    df=parse_day(path.read_bytes(),c,date(2025,3,9),'fixture.json')
    assert df.height==23


def test_budget_denial_never_fetches(monkeypatch):
    from atlas_pipelines.sources.gridstatus import client
    from atlas_pipelines.core.task import RetryableTaskError
    monkeypatch.setattr(client,'credential',lambda:'test')
    monkeypatch.setattr(client,'budget_post',lambda *_:{'wait_seconds':30})
    monkeypatch.setattr(client,'http_get',lambda *a,**k:pytest.fail('HTTP without permit'))
    with pytest.raises(RetryableTaskError):client.fetch('sample',{},24)


def test_lost_release_keeps_raw_response(monkeypatch):
    from atlas_pipelines.sources.gridstatus import client
    from atlas_pipelines.core.http import FetchResult
    monkeypatch.setattr(client,'credential',lambda:'test')
    def budget(action,body):
        if action=='reserve':return {'token':'permit'}
        raise OSError('local connection lost')
    monkeypatch.setattr(client,'budget_post',budget)
    response=FetchResult(200,json.dumps(payload('ercot')).encode(),{},'succeeded',None,'https://api.gridstatus.io/')
    monkeypatch.setattr(client,'http_get',lambda *a,**k:response)
    assert client.fetch('sample',{},24) is response


def test_short_spacing_wait_does_not_spend_task_retry(monkeypatch):
    from atlas_pipelines.sources.gridstatus import client
    from atlas_pipelines.core.http import FetchResult
    monkeypatch.setattr(client, 'credential', lambda: 'test')
    permits = iter([{'wait_seconds': 4}, {'token': 'permit'}])
    monkeypatch.setattr(client, 'budget_post', lambda action, body: next(permits) if action == 'reserve' else {})
    sleeps = []
    monkeypatch.setattr(client.time, 'sleep', sleeps.append)
    response = FetchResult(200, json.dumps(payload('ercot')).encode(), {}, 'succeeded', None, 'https://api.gridstatus.io/')
    monkeypatch.setattr(client, 'http_get', lambda *a, **k: response)
    assert client.fetch('sample', {}, 24) is response
    assert sleeps == [4.1]


def test_exhausted_budget_fails_definitively_without_fetch(monkeypatch):
    # Failure test: Atlas answers 409 on reserve; the client must not call the
    # provider and must fail as a known, non-retryable outcome (not 'unknown').
    import io
    from urllib.error import HTTPError
    from atlas_pipelines.sources.gridstatus import client
    from atlas_pipelines.core.task import DefiniteTaskError
    monkeypatch.setattr(client,'credential',lambda:'test')
    def refuse(req,timeout):
        body=io.BytesIO(json.dumps({'error':'request_budget_exhausted','detail':'rows 95 reserved of 100, asked 24'}).encode())
        raise HTTPError(req.full_url,409,'Conflict',{},body)
    monkeypatch.setattr(client,'urlopen',refuse)
    monkeypatch.setattr(client,'http_get',lambda *a,**k:pytest.fail('HTTP without permit'))
    with pytest.raises(DefiniteTaskError) as e:client.fetch('sample',{},24)
    assert e.value.error_class=='source_budget_exhausted' and 'asked 24' in str(e.value)
