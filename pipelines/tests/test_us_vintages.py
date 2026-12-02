"""Keep real EIA generation observations when a daily partition is revised."""
from pathlib import Path
import polars as pl
import pytest
from atlas_pipelines.defs.us_fundamentals import preserve_generation

def test_generation_observations_survive_refetch():
    root=Path(__file__).resolve().parents[2]/'lake/silver/generation__us_ba_erco'
    files=sorted(root.glob('date=2026-11-18/attempt=*/part-0.parquet'))
    if not files: pytest.skip('real generation sample absent')
    old=pl.read_parquet(files[0]);new=pl.read_parquet(files[-1])
    kept=preserve_generation(new,old)
    keys=['interval_start_utc','source_type','kind','fetched_at_utc']
    assert kept.select(keys).unique().height==kept.height
    assert old.select(keys).join(kept.select(keys),on=keys,how='anti').is_empty()
    assert preserve_generation(new,kept).equals(kept)
    with pytest.raises(ValueError,match='identity'):
        preserve_generation(new,old.with_columns(pl.lit('WRONG').alias('zone')))
