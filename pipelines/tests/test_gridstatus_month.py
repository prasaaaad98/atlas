"""Real November fixtures exercise fall DST and complete monthly materialization."""
from datetime import date
from pathlib import Path
import pytest
from atlas_pipelines.defs.gridstatus_prices import daily_frames
from atlas_pipelines.sources.gridstatus.prices import contracts


@pytest.mark.parametrize('market',['ercot','pjm'])
def test_real_november_month(market):
    root=Path(__file__).resolve().parents[2]
    c=contracts()[market]
    p=root/'local_only/gridstatus/20261130T140941Z'/f'datasets__{c["dataset"]}__query.json'
    if not p.exists():pytest.skip('owner-fetched local Grid Status month absent')
    frames=daily_frames(p.read_bytes(),c,date(2026,11,1),date(2026,11,30),'fixture.json')
    assert len(frames)==29
    assert frames[0].height==25
    assert sum(f.height for f in frames)==697


@pytest.mark.parametrize('status,retry', [(429, True), (503, True), (401, False), (403, False)])
def test_month_http_failure_preserves_bronze(monkeypatch, status, retry):
    from types import SimpleNamespace
    from atlas_pipelines.defs import gridstatus_prices as module
    from atlas_pipelines.core.http import FetchResult
    from atlas_pipelines.core.task import RetryableTaskError
    # Transport fault only; no invented market-data payload.
    response = FetchResult(status, b'', {}, 'failed_definite', 'http', 'https://api.gridstatus.io/', 90)
    monkeypatch.setattr(module.client, 'fetch', lambda *args: response)
    marker = object()
    monkeypatch.setattr(module, 'write_bronze', lambda *a, **k: SimpleNamespace(materialization=marker, checks=[]))
    task = module.monthly_task('ercot', contracts()['ercot'])
    ctx = SimpleNamespace(partition_key='2022-01-01')
    if retry:
        with pytest.raises(RetryableTaskError) as caught:
            task.fn(ctx)
        assert caught.value.materializations == [marker]
        assert caught.value.retry_after_s >= 90
    else:
        assert task.fn(ctx)[0] == [marker]
