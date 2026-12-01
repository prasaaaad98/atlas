"""Native index currency/completeness failures using real pilot simulations."""
from datetime import date
from pathlib import Path
import polars as pl
import pytest
from atlas_pipelines.sim.native_index import build
from atlas_pipelines.defs.sim_entsoe import representative_specs

ROOT = Path(__file__).resolve().parents[2]


def sample():
    path = ROOT/'local_only/gridstatus/pilot-20261130T215937Z/pjm-2026-11-23-sim-daily.parquet'
    if not path.exists(): pytest.skip('real pilot simulation absent')
    return pl.read_parquet(path)


def compute(df):
    return build(df, 'PJM_DAM', 'WESTERN_HUB', 'USD', date(2026,11,1),
                 {s.spec_id:s.power_mw for s in representative_specs()})


def test_native_usd_is_not_converted_or_annualised_when_partial():
    source=sample(); result=compute(source)
    assert result.height==3 and set(result['currency'])=={'USD'}
    assert set(result['band'])=={'upper'} and set(result['days_included'])=={1}
    assert not result['complete'].any() and result['annualised_per_mw'].null_count()==3
    for row in result.iter_rows(named=True):
        original=source.filter(pl.col('spec_id')==row['spec_id'])['revenue'][0]
        assert row['revenue_per_mw']==pytest.approx(original)


@pytest.mark.parametrize('fault',['duplicate','currency','zone','forecast','scenario'])
def test_native_index_blocks_wrong_inputs(fault):
    df=sample()
    if fault=='duplicate': df=pl.concat([df,df.head(1)])
    else:
        column,value={'currency':('currency','EUR'),'zone':('zone','OTHER'),
                      'forecast':('foresight','persistence'),'scenario':('price_source','scenario')}[fault]
        df=df.with_columns(pl.lit(value).alias(column))
    with pytest.raises(ValueError): compute(df)


def test_empty_native_month_is_missing_not_zero():
    result=compute(sample().head(0))
    assert result['revenue_per_mw'].null_count()==3 and not result['complete'].any()
