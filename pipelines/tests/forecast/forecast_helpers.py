"""Shared helpers for the Phase D tests: real ENTSO-E fixture days (local-only) as silver loaders.

The saved fixtures hold no consecutive days, so a test that needs D-1..D-7 states which real day
stands in for each lag (as Phase C's realistic tests do). Calendar rows are built offline from the
registry and the holidays library, as the calendar pipeline does.
"""

import sys
from datetime import date, datetime, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "sim"))

from sim_helpers import FX, M, PRICE_DAYS, price_day, silver_of  # noqa: E402

from atlas_pipelines.core import config  # noqa: E402
from atlas_pipelines.sources.calendar import build as cal  # noqa: E402
from atlas_pipelines.sources.entsoe import load as ld  # noqa: E402

LOAD_FORECASTS = sorted(FX.glob("*_load_forecast_da.xml")) if FX.exists() else []


def price_silver(zone: str, day: str):
    s, _, _ = silver_of(price_day(zone, day))
    return s


def load_forecast_silver(zone: str, day: str, fetched_at: datetime):
    path = next(p for p in LOAD_FORECASTS if p.name.startswith(f"{zone}_{day}_"))
    doc = ld.parse_document(path.read_bytes())
    return ld.build_silver(doc, "forecast", M, zone, date.fromisoformat(day), fetched_at, path.name, "test")


def calendar_frame(year: int):
    zcs, _ = cal.zone_calendars(M)
    special, _ = cal.load_special_days(config.REPO_ROOT / "config" / "calendar" / f"{M.id}.yaml", [z.zone for z in zcs])
    return cal.build(M, year, special, "test")


UTC = timezone.utc
__all__ = ["M", "PRICE_DAYS", "LOAD_FORECASTS", "price_silver", "load_forecast_silver", "calendar_frame", "UTC"]
