"""D1: Open-Meteo Single Runs requests (ADR-D02). No network.

Proves the request asks for exactly one IFS run by its UTC init time (the documented `run` format,
no seconds), refuses times that are not a 00/06/12/18 UTC cycle, uses the same variables and units
as the archive adapter (so silver columns line up), and that fixture names include point and run.
"""

from datetime import datetime, timedelta, timezone

import pytest

from atlas_pipelines.core.markets import load_registry
from atlas_pipelines.sources.openmeteo import archive, runs
from conftest import REPO

REG = load_registry(REPO / "config" / "markets")
LOC = {l.id: l for l in archive.load_locations(REPO / "config" / "locations" / "openmeteo.yaml", REG)}["entsoe:DE_LU"]


def test_request_is_one_ifs_run_by_init_time():
    p = runs.request_params(LOC, datetime(2026, 11, 17, 0, 0, tzinfo=timezone.utc))
    assert p["run"] == "2026-11-17T00:00" and p["models"] == "ecmwf_ifs"
    assert p["hourly"] == ",".join(archive.VARIABLES) and p["wind_speed_unit"] == "ms" and p["timezone"] == "GMT"
    cet = timezone(timedelta(hours=1))
    assert runs.request_params(LOC, datetime(2026, 11, 17, 1, 0, tzinfo=cet))["run"] == "2026-11-17T00:00"


@pytest.mark.parametrize("bad", [datetime(2026, 11, 17, 5, 0, tzinfo=timezone.utc),
                                 datetime(2026, 11, 17, 0, 30, tzinfo=timezone.utc)])
def test_non_cycle_times_are_refused(bad):
    with pytest.raises(ValueError, match="cycle"):
        runs.request_params(LOC, bad)


def test_fixture_name_includes_point_and_run():
    stem = runs.fixture_stem(LOC, datetime(2026, 11, 17, tzinfo=timezone.utc))
    assert stem.startswith("run_") and "2026-11-17T0000Z" in stem and f"{LOC.latitude:.2f}" in stem
