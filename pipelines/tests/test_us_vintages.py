"""Keep real EIA generation observations when a daily partition is revised."""
from pathlib import Path
import polars as pl
import pytest
from atlas_pipelines.defs.us_fundamentals import preserve_generation

def test_archive_task_writes_real_vintages_and_blocks_bad_prior_hash(tmp_path):
    from atlas_pipelines.core.markets import load_registry
    from atlas_pipelines.core.pipeline import TaskDef
    from atlas_pipelines.core.task import TaskContext
    from atlas_pipelines.defs.eia import _write
    from atlas_pipelines.defs.us_fundamentals import with_generation_vintages
    root=Path(__file__).resolve().parents[2]
    files=sorted((root/'lake/silver/generation__us_ba_erco').glob('date=2026-11-18/attempt=*/part-0.parquet'))
    if not files: pytest.skip('real generation sample absent')
    frame=pl.read_parquet(files[0]); market=load_registry(root/'config/markets')['us_ba']
    def source(ctx): return [_write(ctx,frame,'generation__us_ba_erco','generation-3')],[]
    task=with_generation_vintages(TaskDef('source',source,asset_outputs=('silver.generation__us_ba_erco',)),market,'ERCO')
    ctx=TaskContext('test','test','2026-11-18','','','first',None,str(tmp_path),lambda _:True)
    mats,checks=task.fn(ctx)
    archive=next(m for m in mats if m.asset_key=='silver.generation_vintages__us_ba_erco')
    assert pl.read_parquet(tmp_path/archive.uri).height==frame.height
    from dataclasses import replace
    bad=replace(ctx,attempt_id='second',resolve_input=lambda *_:{'uri':archive.uri,'content_hash':'sha256:bad'})
    with pytest.raises(ValueError,match='hash'): task.fn(bad)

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
