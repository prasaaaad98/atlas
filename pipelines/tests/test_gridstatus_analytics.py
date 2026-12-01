"""Monthly analytics over real historical daily files; no external calls."""
from datetime import date, timedelta
from pathlib import Path
from types import SimpleNamespace
import shutil
import polars as pl
import pytest
from atlas_pipelines.core.hashing import sha256_file
from atlas_pipelines.defs.gridstatus_analytics import monthly_task
from atlas_pipelines.sources.gridstatus.prices import contracts

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
def history(tmp_path):
    pointers = {}
    day = date(2022, 2, 1)
    while day.month == 2:
        for asset in ('silver.power_prices__pjm_western_hub', 'gold.sim_daily__pjm_western_hub'):
            layer, dataset = asset.split('.')
            files = sorted((ROOT/'lake'/layer/dataset/f'date={day}').glob('attempt=*/part-0.parquet'))
            if not files:
                pytest.skip('real February 2022 history absent')
            target = tmp_path/f'{dataset}-{day}.parquet'
            shutil.copyfile(files[0], target)
            pointers[asset, str(day)] = dict(uri=target.name, content_hash=sha256_file(target))
        day += timedelta(days=1)
    return SimpleNamespace(lake_root=str(tmp_path), partition_key='2022-02-01', attempt_id='test',
                           resolve_input=lambda asset, day: pointers.get((asset, day))), pointers


def test_complete_month_has_usd_index_spreads_and_report(history):
    ctx, _ = history
    mats, checks = monthly_task('pjm', contracts()['pjm']).fn(ctx)
    assert all(c.passed for c in checks)
    assert len(mats) == 3
    spread, index = [pl.read_parquet(Path(ctx.lake_root)/m.uri) for m in mats[:2]]
    assert spread.height == 28*3 and set(spread['currency']) == {'USD'}
    assert index.height == 3 and index['complete'].all()
    assert set(index['days_included']) == {28}
    assert index['annualised_per_mw'].null_count() == 0
    report = (Path(ctx.lake_root)/mats[2].uri).read_text(encoding='utf-8')
    assert 'USD/MWh' in report and 'perfect foresight' in report


@pytest.mark.parametrize('fault', ['missing', 'hash', 'stale', 'currency'])
def test_month_rejects_invalid_current_inputs(history, fault):
    ctx, pointers = history
    key = ('silver.power_prices__pjm_western_hub', '2022-02-01')
    if fault == 'missing':
        pointers.pop(key)
    elif fault in ('hash', 'stale'):
        pointers[key]['content_hash'] = 'sha256:bad'
        if fault == 'stale':
            key = ('gold.sim_daily__pjm_western_hub', '2022-02-01')
            pointers[('silver.power_prices__pjm_western_hub', '2022-02-01')]['content_hash'] = sha256_file(
                Path(ctx.lake_root)/pointers[('silver.power_prices__pjm_western_hub', '2022-02-01')]['uri'])
            path = Path(ctx.lake_root)/pointers[key]['uri']
            pl.read_parquet(path).with_columns(pl.lit('old').alias('input_snapshot_ids')).write_parquet(path)
            pointers[key]['content_hash'] = sha256_file(path)
    else:
        path = Path(ctx.lake_root)/pointers[key]['uri']
        pl.read_parquet(path).with_columns(pl.lit('EUR').alias('currency')).write_parquet(path)
        pointers[key]['content_hash'] = sha256_file(path)
        simkey = ('gold.sim_daily__pjm_western_hub', '2022-02-01')
        simpath = Path(ctx.lake_root)/pointers[simkey]['uri']
        pl.read_parquet(simpath).with_columns(pl.lit(pointers[key]['content_hash']).alias('input_snapshot_ids')).write_parquet(simpath)
        pointers[simkey]['content_hash'] = sha256_file(simpath)
    mats, checks = monthly_task('pjm', contracts()['pjm']).fn(ctx)
    assert not mats and any(not c.passed and c.severity == 'blocking' for c in checks)

