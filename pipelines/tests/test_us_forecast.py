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
