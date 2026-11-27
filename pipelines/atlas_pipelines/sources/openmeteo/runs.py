"""Open-Meteo Single Runs adapter: one weather-model run by its initialisation time (Phase D, D1; ADR-D02).

Why it exists: weather features must come from a forecast run published before as_of, never from
stitched historical forecasts or the archive (actual weather). This requests the full forecast of
the ECMWF IFS run initialised at `run_init` (UTC) for one location. D1 step 1 (this file): request
building and fixture saving. Parsing to silver comes next, written against the owner-saved real
responses (CLAUDE.md: fixtures first, no guessed formats).
Who calls it: `python -m atlas_pipelines fetch-fixture openmeteo-run` (cli.py), later the weather
forecast pipeline.

API facts used here, from https://open-meteo.com/en/docs/single-runs-api (read 2026-11-27):
  endpoint https://single-runs-api.open-meteo.com/v1/forecast; accepts the Forecast API's parameters
  plus a required `run` = UTC init time in ISO 8601 without seconds ("2024-06-01T00:00"), which must
  be a valid cycle (00/06/12/18 UTC for IFS); `models=ecmwf_ifs` (the page's own example); IFS runs
  archived from 2024-03-14; a 00 UTC global run is generally accessible from about 04-06 UTC.
  Not stated on the page (to be confirmed from the saved responses): the JSON layout, error body,
  and whether `ecmwf_ifs` is the 9 km HRES or the 0.25 degree product.
Terms: non-commercial only (docs/data/sources/openmeteo.md); commercial_use false.
"""

from __future__ import annotations

from datetime import datetime, timezone

from atlas_pipelines.sources.openmeteo.archive import VARIABLES, Location

BASE_URL = "https://single-runs-api.open-meteo.com/v1/forecast"
MODEL = "ecmwf_ifs"
FORECAST_DAYS = 3          # the run's D-1 init covers D and D+1 (rolling 48 h, D7) with margin
VALID_CYCLES = (0, 6, 12, 18)
ARCHIVE_START = datetime(2024, 3, 14, tzinfo=timezone.utc)


def run_string(run_init: datetime) -> str:
    if run_init.tzinfo is None or run_init.utcoffset() != timezone.utc.utcoffset(None):
        run_init = run_init.astimezone(timezone.utc)
    if run_init.hour not in VALID_CYCLES or run_init.minute or run_init.second:
        raise ValueError(f"run {run_init.isoformat()} is not a 00/06/12/18 UTC cycle")
    return run_init.strftime("%Y-%m-%dT%H:%M")


def request_params(loc: Location, run_init: datetime) -> dict:
    return {
        "latitude": f"{loc.latitude:.4f}",
        "longitude": f"{loc.longitude:.4f}",
        "run": run_string(run_init),
        "models": MODEL,
        "hourly": ",".join(VARIABLES),
        "forecast_days": FORECAST_DAYS,
        "timezone": "GMT",
        "timeformat": "iso8601",
        "wind_speed_unit": "ms",
    }


def fixture_stem(loc: Location, run_init: datetime) -> str:
    """Includes the point and the run, so nothing is ever overwritten."""
    return f"run_{loc.slug}_{run_init.strftime('%Y-%m-%dT%H%MZ')}_{loc.latitude:.2f}_{loc.longitude:.2f}"
