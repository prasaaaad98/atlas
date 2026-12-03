"""PyPSA-Eur CO2 price file from the real saved EEX auction rows (no network, nothing invented).

Called by pipelines-test; skips when the owner-fetched EEX observations are absent.
Failure tests: missing month, partial-hour range, wrong rolling window.
"""
import csv
import json
from datetime import datetime

import pytest
import yaml

from atlas_pipelines.lt.co2_file import check_rolling_window, hourly_rows, versions_row, write
from atlas_pipelines.sources.eex.auctions import monthly_proxy
from conftest import REPO


@pytest.fixture
def proxy():
    path = REPO / "pipelines/tests/fixtures_local/eex_auctions/rows.json"
    if not path.exists():
        pytest.skip("owner-fetched EEX observations required")
    rows = [r for r in json.loads(path.read_text()) if r["auction_date"].startswith("2023")]
    return monthly_proxy(rows, [2023], yaml.safe_load((REPO / "config/lt/carbon.yaml").read_text()))


def test_every_hour_of_the_year_gets_its_own_month(proxy):
    rows = hourly_rows(proxy, datetime(2023, 1, 1), datetime(2023, 12, 31, 23))
    assert len(rows) == 8760
    assert rows[0][0] == "2023-01-01 00:00:00" and rows[-1][0] == "2023-12-31 23:00:00"
    monthly = {m["month"]: m["price_eur_per_tonne"] for m in proxy["months"]}
    for t, price in rows:
        assert price == monthly[t[:7]]
    # Step at the boundary, not a blend: the last January hour is January's value.
    jan_end = rows[31 * 24 - 1]
    feb_start = rows[31 * 24]
    assert jan_end == ("2023-01-31 23:00:00", monthly["2023-01"])
    assert feb_start == ("2023-02-01 00:00:00", monthly["2023-02"])


def test_missing_month_fails_instead_of_carrying_forward(proxy):
    gap = {**proxy, "months": [m for m in proxy["months"] if m["month"] != "2023-07"]}
    with pytest.raises(ValueError, match="2023-07"):
        hourly_rows(gap, datetime(2023, 1, 1), datetime(2023, 12, 31, 23))


def test_range_outside_proxy_years_fails(proxy):
    with pytest.raises(ValueError, match="2024-01"):
        hourly_rows(proxy, datetime(2023, 12, 31), datetime(2024, 1, 1, 5))


def test_partial_hours_and_reversed_range_fail(proxy):
    with pytest.raises(ValueError):
        hourly_rows(proxy, datetime(2023, 1, 1, 0, 30), datetime(2023, 1, 2))
    with pytest.raises(ValueError):
        hourly_rows(proxy, datetime(2023, 1, 2), datetime(2023, 1, 1))


def test_hourly_file_requires_rolling_window_one():
    check_rolling_window({"costs": {"emission_prices": {"rolling_window": 1}}})
    with pytest.raises(ValueError, match="rolling_window"):
        check_rolling_window({"costs": {"emission_prices": {"rolling_window": 90}}})
    with pytest.raises(ValueError):
        check_rolling_window({})


def test_written_file_matches_rows_and_records_hash(proxy, tmp_path):
    rows = hourly_rows(proxy, datetime(2023, 1, 1), datetime(2023, 1, 1, 23))
    record = write(tmp_path, "test-v1", rows, {"source": {"sha256": "x"}})
    path = tmp_path / "data/instrat_co2_prices/build/test-v1/prices_eu_ets_all.csv"
    with path.open(newline="") as f:
        back = list(csv.reader(f))
    assert back[0] == ["date", "price"]
    assert [(t, float(p)) for t, p in back[1:]] == rows
    assert record["rows"] == 24 and len(record["sha256"]) == 64
    assert (path.parent / "prices_eu_ets_all.csv.provenance.json").exists()
    line = versions_row("test-v1", "2026-12-03", "note, with comma", "https://example.org/a.zip")
    assert line.count(",") == 6 and line.startswith("instrat_co2_prices,test-v1,build,")
    with pytest.raises(ValueError, match="http"):
        versions_row("test-v1", "2026-12-03", "n", "local")


def test_registry_keeps_earlier_years_and_replaces_the_same_version():
    from atlas_pipelines.lt.co2_file import merge_versions
    r23 = versions_row("eex-t3pa-monthly-2023-v1", "2026-12-03", "a", "https://example.org/a.zip")
    r24 = versions_row("eex-t3pa-monthly-2024-v1", "2026-12-04", "b", "https://example.org/a.zip")
    text = merge_versions("", r23)
    text = merge_versions(text, r24)
    demoted = r23.strip().replace(",latest supported,", ",supported,")   # one `latest` per dataset/source
    assert text.splitlines()[1:] == [r24.strip(), demoted]           # upstream order: newest version first
    again = merge_versions(text, versions_row("eex-t3pa-monthly-2023-v1", "2026-12-05", "c", "https://example.org/a.zip"))
    lines = again.splitlines()
    assert len(lines) == 3 and lines[1] == r24.strip() and "2026-12-05" in lines[2]
    v10 = versions_row("eex-t3pa-monthly-2023-v10", "2026-12-05", "d", "https://example.org/a.zip")
    final = merge_versions(again, v10).splitlines()
    assert final[2].split(",")[1] == "eex-t3pa-monthly-2023-v10"           # natural order: after 2024, before 2023-v1
    assert [ln.split(",")[3] for ln in final[1:]] == ["latest supported", "supported", "supported"]   # one latest
    with pytest.raises(ValueError):
        merge_versions("bad,header\n", r23)
