"""Real saved US forecasts test chronological interval calibration invariants."""
from datetime import date
from pathlib import Path
import numpy as np
import polars as pl
import pytest
from atlas_pipelines.forecast.us_calibration import fit_offsets, apply_offsets

ROOT=Path(__file__).resolve().parents[2]

def sample():
    files=sorted((ROOT/'reports/forecast/us_backtests').glob('ercot-2025-01-01-2025-12-31-*/f1-forecasts.parquet'))
    if not files: pytest.skip('real US forecasts absent')
    return pl.read_parquet(files[-1]).filter(pl.col('model_id')=='lear')

def test_calibration_preserves_median_and_rejects_overlap():
    f=sample(); cut=date(2025,3,1)
    train=f.filter(pl.col('delivery_date')<cut); test=f.filter(pl.col('delivery_date')>=cut)
    offsets=fit_offsets(train,cut)
    out=apply_offsets(test,offsets)
    assert out['q50'].equals(test['q50'])
    q=['q05','q10','q25','q50','q75','q90','q95']
    assert np.all(np.diff(out.select(q).to_numpy(),axis=1)>=0)
    assert (out['q05']<=test['q05']).all() and (out['q95']>=test['q95']).all()
    with pytest.raises(ValueError,match='overlap'): apply_offsets(train,offsets)
    with pytest.raises(ValueError,match='cutoff'): fit_offsets(f,cut)

def test_calibration_rejects_duplicate_and_nonfinite():
    f=sample()
    with pytest.raises(ValueError,match='duplicate'): fit_offsets(pl.concat([f,f]),date(2026,1,1))
    with pytest.raises(ValueError,match='finite'):
        fit_offsets(f.with_columns(pl.lit(float('nan')).alias('actual')),date(2026,1,1))
