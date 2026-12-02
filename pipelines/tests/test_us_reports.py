"""US scorecards remain native USD and isolated from European research runs."""
import json
import shutil
from pathlib import Path
import polars as pl
import pytest
from atlas_pipelines.serving.us_reports import reports

ROOT=Path(__file__).resolve().parents[2]


def test_saved_us_report_and_currency_guard(tmp_path):
    paths=sorted((ROOT/'reports/forecast/us_backtests').glob('ercot-*/manifest.json'))
    if not paths: pytest.skip('real US backtest absent')
    source=paths[0]; target=tmp_path/'run'; target.mkdir()
    manifest=json.loads(source.read_text()); manifest['complete']=True
    (target/'manifest.json').write_text(json.dumps(manifest))
    shutil.copyfile(source.parent/'scorecard.parquet',target/'scorecard.parquet')
    result=reports(tmp_path,'HB_NORTH')
    assert len(result)==1 and result[0]['publishable'] is False
    assert {r['currency'] for r in result[0]['rows']}=={'USD'}
    assert reports(tmp_path,'WESTERN_HUB')==[]
    path=target/'scorecard.parquet'
    pl.read_parquet(path).with_columns(pl.lit('EUR').alias('currency')).write_parquet(path)
    with pytest.raises(ValueError): reports(tmp_path,'HB_NORTH')
