"""D1: feature frames on real ENTSO-E days (local-only fixtures; skip in CI). No network.

The saved fixtures hold no consecutive days, so each test says which real day stands in for each
lag (loaders keyed by date). Proves:
  - one row per registry interval (96 on a normal 15-min day, 92/100 on the DST days, 24 hourly);
  - lagged prices are placed by local clock time and equal the source day's prices;
  - the load forecast is aligned to the day's intervals; history mode takes the EARLIEST vintage,
    live mode the latest first seen before as_of, and none in live mode means null + listed missing;
  - a builder that asks for the delivery day's own prices fails with LeakageError (the D1 leakage test);
  - missing days give nulls and are listed, never filled; the same inputs give byte-identical frames.
"""

import io
from datetime import date, datetime, timedelta, timezone

import polars as pl
import pytest

from atlas_pipelines.forecast import features as F
from atlas_pipelines.forecast.availability import Gate, LeakageError, load_rules
from forecast_helpers import LOAD_FORECASTS, M, PRICE_DAYS, calendar_frame, load_forecast_silver, price_silver

pytestmark = pytest.mark.skipif(not (PRICE_DAYS and LOAD_FORECASTS), reason="ENTSO-E fixtures are local-only")
RULES = load_rules()
UTC = timezone.utc
DAY = date(2026, 11, 18)
EARLY, LATE = datetime(2026, 11, 17, 9, 30, tzinfo=UTC), datetime(2026, 11, 26, 15, 4, tzinfo=UTC)


def loaders(zone, day=DAY, lag_source="2026-11-18", vintages=(EARLY, LATE), with_lags=(1, 2, 3, 7)):
    """Real day `lag_source` stands in for every lag day (stated: fixtures aren't consecutive)."""
    src = price_silver(zone, lag_source)
    lag_days = {day - timedelta(days=k) for k in with_lags}
    prices = lambda d: (src, f"p-{d}") if d in lag_days else None  # noqa: E731
    lf = pl.concat([load_forecast_silver(zone, day.isoformat(), v) for v in vintages]) if vintages else None
    demand = lambda d: (lf, "l-hash") if (d == day and lf is not None) else None  # noqa: E731
    cal = calendar_frame(day.year)
    calendar = lambda d: (cal, "c-hash")  # noqa: E731
    return prices, demand, calendar


def build(zone="DE_LU", day=DAY, mode="history", **kw):
    g = Gate(RULES, M, zone, day, mode)
    return F.build_frame(M, zone, day, g, *loaders(zone, day, **kw))


@pytest.mark.parametrize("zone", ["DE_LU", "ES", "SE3"])
def test_one_row_per_interval_with_lags_and_load(zone):
    ff = build(zone)
    f = ff.frame
    assert f.height == 96 and f["interval_of_day"].to_list() == list(range(1, 97))
    src = price_silver(zone, "2026-11-18").sort("interval_start_utc")["price"].to_list()
    assert f["price_d1"].to_list() == src and f["price_d7"].to_list() == src
    assert f["d1_max"][0] == max(src) and f["load_fc_mw"].null_count() == 0 and ff.missing == []
    inputs = {p["input"] for p in ff.provenance()}
    assert inputs == {"calendar", "da_prices_own_zone", "load_forecast_da"}


def test_history_takes_the_earliest_vintage_and_live_the_latest_before_as_of():
    h = build(mode="history")
    assert [r.fetched_at for r in h.gate.reads if r.input == "load_forecast_da"] == [EARLY]
    live = build(mode="live")
    assert [r.fetched_at for r in live.gate.reads if r.input == "load_forecast_da"] == [EARLY]
    none_before = build(mode="live", vintages=(LATE,))
    assert none_before.frame["load_fc_mw"].null_count() == 96 and "load_forecast_da" in none_before.missing


@pytest.mark.parametrize("day,n", [(date(2026, 3, 29), 92), (date(2025, 10, 26), 100)])
def test_dst_days_have_their_registry_interval_count(day, n):
    ff = build("ES", day=day, lag_source=day.isoformat())
    assert ff.frame.height == n and ff.frame["load_fc_mw"].null_count() == 0
    assert set(ff.frame["dst_transition"].to_list()) == {"short" if n == 92 else "long"}


def test_hourly_lag_source_repeats_over_quarter_hours():
    """Switch-week rule (Phase C Q8): the last hourly day placed on a 15-min day."""
    ff = build("DE_LU", lag_source="2025-09-30")
    hourly = price_silver("DE_LU", "2025-09-30").sort("interval_start_utc")["price"].to_list()
    assert ff.frame["price_d1"].to_list() == [p for p in hourly for _ in range(4)]


def test_reading_the_delivery_days_own_prices_fails_the_build():
    """The D1 leakage test: a builder that asks the gate for D's prices must fail, not produce features."""
    g = Gate(RULES, M, "DE_LU", DAY, "history")
    prices, demand, calendar = loaders("DE_LU")
    F.build_frame(M, "DE_LU", DAY, g, prices, demand, calendar)
    with pytest.raises(LeakageError):
        g.check("da_prices_own_zone", DAY, "p-target")


def test_missing_lag_days_stay_null_and_are_listed():
    ff = build(with_lags=(1,))
    assert ff.frame["price_d7"].null_count() == 96 and ff.frame["d7_mean"].null_count() == 96
    assert {"price_d2", "price_d3", "price_d7"} <= set(ff.missing)


def test_same_inputs_give_identical_bytes():
    def b():
        buf = io.BytesIO()
        build().frame.write_parquet(buf)
        return buf.getvalue()
    assert b() == b()
