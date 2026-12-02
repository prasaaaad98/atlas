"""US shadow guards use real saved price/bronze files; no network in these tests."""
from datetime import date,datetime,timedelta,timezone
from pathlib import Path
import polars as pl
import pytest
from atlas_pipelines.core.markets import load_registry
from atlas_pipelines.core.task import TaskContext
from atlas_pipelines.core.hashing import sha256_file
from atlas_pipelines.forecast.us import USReader
from atlas_pipelines.defs.us_shadow import forecast_task
from test_us_forecast import reader,ROOT

def test_verified_bronze_timestamp_and_late_observation():
    r=reader(); day=date(2026,11,23); got=r.prices(day)
    if got is None: pytest.skip('real US prices absent')
    uri=got[0]['source_uri'][0]; bits=Path(uri).parts
    part=bits[-3].split('=',1)[1]
    asset='bronze.gridstatus_'+bits[2]
    r.index[asset,part]={'uri':uri,'content_hash':sha256_file(ROOT/'lake'/uri)}
    observed=r.price_observed_at(day,got[0])
    assert observed.year==2026
    r.observation_cutoff=observed-timedelta(seconds=1)
    with pytest.raises(ValueError,match='observed'): r.prices(day)
    r.observation_cutoff=observed+timedelta(seconds=1)
    assert r.prices(day) is not None
    r.index[asset,part]['content_hash']='sha256:bad'
    r._observation_cache.clear()
    with pytest.raises(ValueError,match='hash'): r.price_observed_at(day,got[0])

def test_shadow_refuses_late_and_existing_before_reading(tmp_path):
    reg=load_registry(ROOT/'config/markets'); market=reg['ercot']
    task=forecast_task(market,reg['us_ba'],now=lambda:datetime(2026,12,3,tzinfo=timezone.utc))
    ctx=TaskContext('test','test','2026-12-02','','','test',None,str(tmp_path),lambda _:True)
    mats,checks=task.fn(ctx)
    assert not mats and any(c.check_name=='before_gate_closure' and not c.passed for c in checks)
    ctx=TaskContext('test','test','2026-12-04','','','test',None,str(tmp_path),lambda _:True,
                    resolve_input=lambda *_:{'uri':'already'})
    mats,checks=task.fn(ctx)
    assert not mats and any(c.check_name=='not_already_forecast' and not c.passed for c in checks)

def test_real_us_backtest_replay_scores_in_native_units():
    """Offline replay metadata is hypothetical; it never enters the live lake."""
    from atlas_pipelines.forecast.shadow import score_day
    from atlas_pipelines.forecast.availability import as_of_for
    from atlas_pipelines.defs.sim_entsoe import representative_specs
    runs=sorted((ROOT/'reports/forecast/us_backtests').glob('ercot-2025-01-01-2025-12-31-*'))
    if not runs: pytest.skip('real US backtest absent')
    run=runs[-1]
    f=pl.read_parquet(run/'f1-forecasts.parquet').filter((pl.col('delivery_date')==date(2025,1,1))&(pl.col('model_id')=='lear'))
    prices=sorted((ROOT/'lake/silver/power_prices__ercot_hb_north/date=2025-01-01').glob('attempt=*/part-0.parquet'))
    if not prices: pytest.skip('real US actuals absent')
    actual=pl.read_parquet(prices[0]); m=load_registry(ROOT/'config/markets')['ercot']; day=date(2025,1,1)
    gate=as_of_for(m,day).astimezone(timezone.utc)
    f=f.with_columns(pl.lit(gate-timedelta(minutes=1)).alias('run_at'),pl.lit(gate).alias('as_of'),
                    pl.lit('offline-replay').alias('model_version'),pl.lit(0.).alias('crossing_rate_raw'))
    scores,errors=score_day(m,'HB_NORTH',day,f,'real-derived-replay',actual,representative_specs(),['lear'],[])
    assert not errors and scores.height==3
    expected=pl.read_parquet(run/'f1-simulations.parquet').filter((pl.col('local_date')==day)&(pl.col('foresight')=='model:lear')).sort('spec_id')
    assert scores.sort('spec_id')['revenue'].to_list()==expected['revenue'].to_list()
    late=f.with_columns(pl.col('as_of').alias('run_at'))
    _,errors=score_day(m,'HB_NORTH',day,late,'late-replay',actual,representative_specs(),['lear'],[])
    assert errors

def test_finish_after_gate_cannot_publish(monkeypatch,tmp_path):
    from atlas_pipelines.defs import us_shadow
    from atlas_pipelines.forecast.availability import as_of_for
    reg=load_registry(ROOT/'config/markets'); m=reg['pjm']; day=date(2026,12,3)
    gate=as_of_for(m,day); times=iter([gate-timedelta(minutes=1),gate])
    monkeypatch.setattr(us_shadow,'calibration',lambda _ :({'model_id':'lear'},'test-config-hash'))
    monkeypatch.setattr(us_shadow.shadow,'forecast_day',lambda *a,**kw:(pl.DataFrame(),
                      {'as_of':gate.isoformat(),'models':{'naive_persistence':'ok','lear':'ok','lear_cal':'ok'},
                       'missing_inputs':[],'reads':[]}))
    task=forecast_task(m,reg['us_ba'],now=lambda:next(times))
    ctx=TaskContext('test','test',str(day),'','','test',None,str(tmp_path),lambda _:True)
    mats,checks=task.fn(ctx)
    assert not mats and any(c.check_name=='before_gate_closure' and not c.passed for c in checks)


def test_atlas_deadline_matches_gate_closure_including_dst_days():
    # The engine-side deadline must equal the in-task gate (as_of_for) so a run
    # queued past gate closure is cancelled by Atlas, not just refused on start.
    from zoneinfo import ZoneInfo
    from atlas_pipelines.defs.us_shadow import us_shadow_pipelines
    from atlas_pipelines.forecast.availability import as_of_for
    reg=load_registry(ROOT/'config/markets')
    pipes={p.name:p for p in us_shadow_pipelines(reg)}
    for key in ('ercot','pjm'):
        m=reg[key]; rule=pipes[f'shadow_{key}_daily'].deadline
        assert rule['relative_to']=='partition_start' and rule['late_policy']=='cancel'
        assert pipes[f'shadow_score_{key}_daily'].deadline is None
        for day in (date(2026,12,3),date(2026,3,8),date(2026,3,9),date(2026,11,1),date(2026,11,2)):
            start=datetime.combine(day,datetime.min.time(),ZoneInfo(m.timezone)).astimezone(timezone.utc)  # Atlas: absolute UTC minutes
            assert start+timedelta(minutes=rule['offset_minutes'])==as_of_for(m,day),(key,day)
