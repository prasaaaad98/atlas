"""Reports use current pointers and reject tampering; no provider calls."""
from pathlib import Path
import pytest
from atlas_pipelines.core.hashing import sha256_file
from atlas_pipelines.serving.reports import read_report


def test_report_requires_known_zone_month_and_matching_hash(tmp_path):
    # Real report text produced by the historical analytics test is tested there;
    # this test exercises pointer integrity, not invented market observations.
    source=Path(__file__).resolve().parents[2]/'docs/adrs/B12-gridstatus-analytics.md'
    if not source.exists(): pytest.skip('local design document absent')
    path=tmp_path/'report.md'
    path.write_bytes(source.read_bytes())
    pointer=dict(uri='report.md',content_hash=sha256_file(path))
    resolver=lambda asset,month:pointer
    result=read_report(str(tmp_path),'HB_NORTH','2026-11-01',resolver)
    assert result['currency']=='USD' and result['publishable'] is False
    with pytest.raises(ValueError): read_report(str(tmp_path),'OTHER','2026-11-01',resolver)
    with pytest.raises(ValueError): read_report(str(tmp_path),'HB_NORTH','2026-11-02',resolver)
    pointer['content_hash']='sha256:bad'
    with pytest.raises(ValueError,match='hash'): read_report(str(tmp_path),'HB_NORTH','2026-11-01',resolver)
    with pytest.raises(FileNotFoundError): read_report(str(tmp_path),'HB_NORTH','2026-11-01',lambda *a:None)
