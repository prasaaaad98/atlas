"""Real US pilot data must be available internally with correct currency labels."""
from datetime import date
from pathlib import Path
import polars as pl
import pytest
from zoneinfo import ZoneInfo
from atlas_pipelines.sim.spreads import compute
from atlas_pipelines.serving.views import market_metadata
from atlas_pipelines.core.catalog import build_catalog
from atlas_pipelines.serving.views import Serving, NotPublishable
from atlas_pipelines.sim.native_index import build
from atlas_pipelines.defs.sim_entsoe import representative_specs

ROOT=Path(__file__).resolve().parents[2]


def test_us_views_are_visible_labelled_and_not_public(tmp_path):
    src=ROOT/'local_only/gridstatus/pilot-20261130T215937Z'
    if not src.exists(): pytest.skip('real pilot fixture absent')
    pointers=[]
    for hub,slug in [('ercot','ercot_hb_north'),('pjm','pjm_western_hub')]:
        price=pl.read_parquet(src/f'{hub}-2026-11-23-prices.parquet')
        daily=pl.read_parquet(src/f'{hub}-2026-11-23-sim-daily.parquet')
        ix=build(daily,price['market'][0],price['zone'][0],'USD',date(2026,11,1),
                 {s.spec_id:s.power_mw for s in representative_specs()})
        metadata=next(m for m in market_metadata() if m['zone']==price['zone'][0])
        spread,_=compute(price,date(2026,11,23),24,ZoneInfo(metadata['timezone']),'real-pilot','real-pilot')
        dispatch=pl.read_parquet(src/f'{hub}-2026-11-23-dispatch.parquet')
        for asset,frame in [('silver.power_prices__'+slug,price),('gold.battery_index_monthly__'+slug,ix),
                            ('gold.spread_index__'+slug,spread),('gold.sim_dispatch__'+slug,dispatch)]:
            filename=asset+'.parquet'; frame.write_parquet(tmp_path/filename)
            pointers.append({'asset_key':asset,'partition_key':'2026-11-01','uri':filename})
    build_catalog(str(tmp_path),pointers)
    s=Serving(str(tmp_path))
    result=s.query('prices_daily',zone='HB_NORTH')
    assert result.height==1 and result['currency'][0]=='USD'
    assert result['market'][0]=='ERCOT_DAM'
    assert s.query('prices_daily',zone='DE_LU').is_empty()
    ix=s.query('battery_index_monthly',zone='WESTERN_HUB')
    assert ix.height==3 and set(ix['currency'])=={'USD'} and not ix['complete'].any()
    assert set(s.query('dispatch_day',zone='HB_NORTH')['currency'])=={'USD'}
    assert set(s.query('spreads',zone='WESTERN_HUB')['currency'])=={'USD'}
    with pytest.raises(NotPublishable): s.query('battery_index_monthly',public=True)
    with pytest.raises(NotPublishable): s.query('prices_daily',zone='HB_NORTH',public=True)
    s.con.close()
