"""US research features use real lake prices; late fundamentals never leak."""
from datetime import date, datetime, timezone
from pathlib import Path
import polars as pl
import pytest
from atlas_pipelines.core.markets import load_registry
from atlas_pipelines.core.hashing import sha256_file
from atlas_pipelines.forecast.us import USReader, eligible_actuals

ROOT=Path(__file__).resolve().parents[2]


def reader():
    reg=load_registry(ROOT/'config/markets')
    index={}
    for folder in (ROOT/'lake/silver/power_prices__ercot_hb_north').glob('date=2026-11-*'):
        files=sorted(folder.glob('attempt=*/part-0.parquet'))
        if files:
            path=files[0]
            index['silver.power_prices__ercot_hb_north',folder.name[5:]]=dict(uri=path.relative_to(ROOT/'lake').as_posix(),content_hash=sha256_file(path))
    return USReader(str(ROOT/'lake'),reg['ercot'],'HB_NORTH',reg['us_ba'],index=index)


def test_us_gate_and_target_never_used_as_feature():
    r=reader()
    day=date(2026,11,23)
    if r.prices(day) is None: pytest.skip('real historical prices absent')
    ff=r.features(day)
    assert ff.gate.as_of.hour==10
    assert all(x.source_day<day for x in ff.gate.reads if x.input=='da_prices_own_zone')
    assert ff.frame['market'].unique().to_list()==['ERCOT_DAM']
    assert ff.frame['load_fc_mw'].null_count()==24
    assert ff.frame['demand_actual_d7_mw'].null_count()==24
    assert all(x.known_at<=ff.gate.as_of for x in ff.gate.reads)


def test_wrong_price_identity_blocks(monkeypatch):
    r=reader(); day=date(2026,11,23)
    got=r.prices(day)
    if got is None: pytest.skip('real prices absent')
    monkeypatch.setattr(r,'_read',lambda *a:(got[0].with_columns(pl.lit('EUR').alias('currency')),got[1]))
    with pytest.raises(ValueError,match='currency'): r.prices(day)


def test_actuals_need_observation_before_cutoff():
    r=reader()
    got=r._read('silver.demand__us_ba_erco','2026-11-18')
    if got is None: pytest.skip('real EIA daily fixture absent')
    frame=got[0]
    before=min(frame['fetched_at_utc']).replace(year=2020)
    assert eligible_actuals(frame,before,'ERCO').is_empty()
    after=max(frame['fetched_at_utc'])
    selected=eligible_actuals(frame,after,'ERCO')
    assert selected.height and set(selected['kind'])=={'actual'}
    with pytest.raises(ValueError): eligible_actuals(frame,after,'PJM')


def test_live_prices_require_observed_vintage():
    r=reader(); day=date(2026,11,23)
    if r.prices(day) is None: pytest.skip('real prices absent')
    with pytest.raises(ValueError,match='observed'): r.features(day,mode='live')


def test_us_fundamentals_scope_and_model_features():
    from atlas_pipelines.defs.us_fundamentals import us_fundamental_pipelines
    from atlas_pipelines.forecast.models.lgbm_q import matrix, FEATURES
    from atlas_pipelines.forecast.us import EXTRA_FEATURES
    reg=load_registry(ROOT/'config/markets')
    p=us_fundamental_pipelines(reg)[0]
    assert {t.name for t in p.tasks}=={'ingest_erco','ingest_pjm','fuel_erco','fuel_pjm'}
    assert all(t.limit_key=='eia' for t in p.tasks)
    assert us_fundamental_pipelines({})==[]
    r=reader(); day=date(2026,11,23)
    if r.prices(day) is None: pytest.skip('real prices absent')
    ff=r.features(day)
    assert matrix(ff.frame,FEATURES+EXTRA_FEATURES).shape==(24,len(FEATURES)+2)


def test_us_rules_come_from_availability_config():
    # One source of rules: the YAML must reproduce the semantics USReader used
    # inline before, and both hubs must be covered.
    from atlas_pipelines.forecast.availability import load_rules
    from atlas_pipelines.forecast.us import us_rules
    for zone in ('HB_NORTH','WESTERN_HUB'):
        inputs=us_rules(zone)['inputs']
        got={k:(v['status'],v['rule']['kind'],zone in v['available_for']) for k,v in inputs.items()}
        assert got=={'calendar':('sourced','always',True),
                     'da_prices_own_zone':('assumed','published_day_before',True),
                     'load_forecast_da':('excluded','excluded',False),
                     'observed_prices':('measured','first_seen_before_as_of',True),
                     'lagged_fundamentals':('measured','first_seen_before_as_of',True)}
    sources=load_rules()['feature_sources']
    assert sources['gridstatus']['commercial_use']=='unknown' and sources['eia']['commercial_use'] is True
    with pytest.raises(ValueError):us_rules('DE_LU')


def test_config_exclusion_reaches_the_us_gate():
    # Failure test: excluding an input in config must stop the Gate, i.e. the
    # reader really uses the config rather than a private copy.
    from copy import deepcopy
    from atlas_pipelines.forecast.availability import Gate, Unavailable, load_rules
    from atlas_pipelines.forecast.us import us_rules
    raw=deepcopy(load_rules()); raw['us_hubs']['inputs']['lagged_fundamentals']['status']='excluded'
    m=load_registry(Path(__file__).resolve().parents[2]/'config/markets')['ercot']
    gate=Gate(us_rules('HB_NORTH',raw),m,'HB_NORTH',date(2026,12,3),'live')
    with pytest.raises(Unavailable):
        gate.check('lagged_fundamentals',date(2026,11,26),'x',fetched_at=datetime(2026,11,27,tzinfo=timezone.utc))
