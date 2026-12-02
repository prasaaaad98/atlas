"""Daily operations use real hosted responses and offline failure mutations."""
import json
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
import polars as pl
import pytest
from atlas_pipelines.core.http import FetchResult
from atlas_pipelines.core.task import RetryableTaskError
from atlas_pipelines.defs import gridstatus_live as live
from atlas_pipelines.sources.gridstatus.prices import contracts

ROOT = Path(__file__).resolve().parents[2]


def setup(tmp_path, monkeypatch, fault=None, day=date(2026,11,23), now=datetime(2026,11,22,22,tzinfo=timezone.utc),
          pointers=None, price_shift=0.0):
    c = contracts()['ercot']
    c['operations'] = {**c['operations'], 'start': '2026-11-01'}
    path = ROOT/'local_only/gridstatus/20261130T140941Z'/f'datasets__{c["dataset"]}__query.json'
    if not path.exists(): pytest.skip('real hosted fixture absent')
    obj = json.loads(path.read_bytes())
    a,b = live.day_bounds(day,c['timezone'])
    rows = [r for r in obj['data'] if a <= datetime.fromisoformat(r['interval_start_utc']) < b]
    expected = 25 if day == date(2026,11,1) else 24
    assert len(rows) == expected
    if fault == 'missing': rows.pop()
    if fault == 'identity': rows[0]['location'] = 'WRONG'
    if price_shift:   # offline mutation of a real response: a revised value on re-fetch
        rows[0] = {**rows[0], c['price_column']: rows[0][c['price_column']] + price_shift}
    body = json.dumps({'meta': {'hasNextPage': fault == 'pagination'}, 'data': rows}).encode()
    status = 429 if fault == 'rate' else 200
    response = FetchResult(status, body, {}, 'succeeded', None, 'https://api.gridstatus.io/fixture', 90)
    def fetch(dataset, params, bound):
        assert bound == expected+1 and params['limit'] == bound
        return response
    monkeypatch.setattr(live.client, 'fetch', fetch)
    pointers = {} if pointers is None else pointers
    ctx = SimpleNamespace(lake_root=str(tmp_path), partition_key=str(day), attempt_id='test-'+now.strftime('%Y%m%dT%H%M%S'),
                          pipeline='test', task='fetch_ercot', resolve_input=lambda a,k: pointers.get((a,k)))
    task = live.fetch_task('ercot', c, now=lambda: now)
    return task,ctx,c


@pytest.mark.parametrize('day,expected',[(date(2026,11,23),24),(date(2026,11,1),25)])
def test_complete_day_and_observed_receipt(tmp_path, monkeypatch,day,expected):
    task,ctx,c = setup(tmp_path,monkeypatch,day=day)
    mats,checks = task.fn(ctx)
    assert all(x.passed for x in checks if x.severity == 'blocking')
    prices = pl.read_parquet(tmp_path/next(m.uri for m in mats if m.asset_key.startswith('silver.')))
    assert prices.height == expected and set(prices['currency']) == {'USD'}
    obs = pl.read_parquet(tmp_path/next(m.uri for m in mats if 'price_observations' in m.asset_key))
    assert obs['observation_kind'][0] == 'complete_response_received'
    assert obs['observed_at'][0] > obs['nominal_publication_at'][0]


@pytest.mark.parametrize('fault',['missing','rate'])
def test_retry_preserves_bronze(tmp_path,monkeypatch,fault):
    task,ctx,_ = setup(tmp_path,monkeypatch,fault)
    with pytest.raises(RetryableTaskError) as caught: task.fn(ctx)
    assert len(caught.value.materializations) == 1
    assert (tmp_path/caught.value.materializations[0].uri).exists()
    assert caught.value.retry_after_s >= 1800


@pytest.mark.parametrize('fault',['identity','pagination'])
def test_bad_response_blocks_silver(tmp_path,monkeypatch,fault):
    task,ctx,_ = setup(tmp_path,monkeypatch,fault)
    mats,checks = task.fn(ctx)
    assert all(m.asset_key.startswith('bronze.') for m in mats)
    assert any(not x.passed and x.severity == 'blocking' for x in checks)


def test_live_scope_and_schedule():
    from atlas_pipelines.cli import load_schedules
    schedules = load_schedules(ROOT/'config/schedules/gridstatus.yaml')
    for p in live.live_pipelines():
        s = schedules[p.name]
        assert s['offset_days'] == 1 and s['refetch_after_days'] == [2]
        assert s['tz'] == p.partition_tz
        assert all(v['expected_partition_offset'] == 1 for v in p.freshness.values())
        assert p.tasks[0].limit_key == 'gridstatus' and p.tasks[0].max_attempts == 3
        assert p.tasks[1].deps == (p.tasks[0].name,)
        assert any('__live_' in a for t in p.tasks for a in t.asset_outputs)


def test_frozen_history_cannot_be_overwritten(tmp_path,monkeypatch):
    task,ctx,c = setup(tmp_path,monkeypatch)
    c['operations']['start'] = '2026-11-30'
    with pytest.raises(ValueError, match='live'): task.fn(ctx)


def run_and_publish(tmp_path, monkeypatch, pointers, now, price_shift=0.0):
    task,ctx,c = setup(tmp_path,monkeypatch,now=now,pointers=pointers,price_shift=price_shift)
    mats,checks = task.fn(ctx)
    assert all(x.passed for x in checks if x.severity == 'blocking')
    for m in mats: pointers[m.asset_key,m.partition_key] = {'uri':m.uri,'content_hash':m.content_hash}
    return c


def us_reader(tmp_path, pointers):
    from atlas_pipelines.core.markets import load_registry
    from atlas_pipelines.forecast.us import USReader
    reg = load_registry(ROOT/'config/markets')
    return USReader(str(tmp_path),reg['ercot'],'HB_NORTH',reg['us_ba'],resolve=lambda a,k: pointers.get((a,k)))


def test_refetch_keeps_first_receipt_for_unchanged_prices(tmp_path, monkeypatch):
    # Failure scenario: a catch-up re-fetch lands just before a shadow run reads
    # the day. Unchanged values must keep their first receipt time, otherwise the
    # forecast is refused as "observed after start".
    pointers = {}
    first, later = datetime(2026,11,22,22,tzinfo=timezone.utc), datetime(2026,11,24,22,tzinfo=timezone.utc)
    run_and_publish(tmp_path,monkeypatch,pointers,first)
    run_and_publish(tmp_path,monkeypatch,pointers,later)
    key = ('gold.price_observations__ercot_hb_north','2026-11-23')
    obs = pl.read_parquet(tmp_path/pointers[key]['uri'])
    assert obs['observed_at'].to_list() == [first, later] and obs['prices_hash'].n_unique() == 1
    r = us_reader(tmp_path,pointers)
    frame = pl.read_parquet(tmp_path/pointers['silver.power_prices__ercot_hb_north','2026-11-23']['uri'])
    assert r.price_observed_at(date(2026,11,23),frame) == first.replace(microsecond=0)+timedelta(seconds=1)


def test_revised_prices_count_from_their_own_receipt(tmp_path, monkeypatch):
    pointers = {}
    first, later = datetime(2026,11,22,22,tzinfo=timezone.utc), datetime(2026,11,24,22,tzinfo=timezone.utc)
    run_and_publish(tmp_path,monkeypatch,pointers,first)
    run_and_publish(tmp_path,monkeypatch,pointers,later,price_shift=1.0)
    r = us_reader(tmp_path,pointers)
    frame = pl.read_parquet(tmp_path/pointers['silver.power_prices__ercot_hb_north','2026-11-23']['uri'])
    assert r.price_observed_at(date(2026,11,23),frame) == later+timedelta(seconds=1)


def test_tampered_observations_block_reader_and_refetch(tmp_path, monkeypatch):
    pointers = {}
    run_and_publish(tmp_path,monkeypatch,pointers,datetime(2026,11,22,22,tzinfo=timezone.utc))
    key = ('gold.price_observations__ercot_hb_north','2026-11-23')
    pointers[key] = {**pointers[key],'content_hash':'sha256:bad'}
    r = us_reader(tmp_path,pointers)
    frame = pl.read_parquet(tmp_path/pointers['silver.power_prices__ercot_hb_north','2026-11-23']['uri'])
    with pytest.raises(ValueError,match='observations hash'): r.price_observed_at(date(2026,11,23),frame)
    task,ctx,_ = setup(tmp_path,monkeypatch,now=datetime(2026,11,24,22,tzinfo=timezone.utc),pointers=pointers)
    mats,checks = task.fn(ctx)
    assert any(x.check_name == 'observations_hash_matches' and not x.passed for x in checks)
    assert not any(m.asset_key.startswith(('silver.','gold.')) for m in mats)
