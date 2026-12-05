"""LT benchmark comparison on REAL stored ENTSO-E prices (local lake; skipped when absent).

No invented prices: the "model" side is real observed data too (the zone itself for the
identity case, Spain's real prices as a deliberately wrong model for DE_LU). Failure tests:
missing model hour, unknown bus, non-finite price, incomplete local day, DST (23-hour) day.
"""

from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import polars as pl
import pytest

from atlas_pipelines.core.hashing import sha256_file
from atlas_pipelines.core.manifest import read_pointer
from atlas_pipelines.defs.sim_entsoe import representative_specs
from atlas_pipelines.lt import compare as C
from conftest import REPO

LAKE = REPO / "lake"
FIRST = datetime(2023, 1, 16, tzinfo=timezone.utc)


def observed(zone: str, first: date, days: int, any_attempt: bool = False) -> pl.DataFrame:
    # Atlas-run lakes keep current pointers in Postgres; unit tests never call Atlas, so use a
    # file pointer when one exists, else the partition's single attempt (ambiguity -> skip).
    # any_attempt: a test of join plumbing may take the first of several real stored attempts.
    frames = []
    asset = f"silver.power_prices__entsoe_{zone.lower()}"
    for i in range(days):
        key = (first + timedelta(days=i)).isoformat()
        p = read_pointer(str(LAKE), asset, key)
        if p is not None:
            path = LAKE / p["uri"]
            assert sha256_file(path) == p["content_hash"]
        else:
            files = sorted((LAKE / "silver" / asset.split(".", 1)[1] / f"date={key}").glob("attempt=*/part-0.parquet"))
            if not files or (len(files) > 1 and not any_attempt):
                pytest.skip("real ENTSO-E prices are local-only (absent or ambiguous partition)")
            path = files[0]
        frames.append(pl.read_parquet(path))
    return pl.concat(frames)


def as_model(frame: pl.DataFrame, bus: str) -> pl.DataFrame:
    # Real prices relabelled as a model bus: tests the plumbing, not a model claim.
    return frame.select("interval_start_utc", pl.lit(bus).alias("bus"), "price")


@pytest.fixture(scope="module")
def de():
    return observed("DE_LU", date(2023, 1, 15), 9)


def test_identity_gives_zero_error_and_full_capture(de):
    joined, checks = C.join_zone(as_model(de, "DE00"), de, "DE_LU", "DE00", FIRST, 168)
    assert all(c.passed for c in checks)
    m = C.hourly_metrics(joined)
    assert m["hours"] == 168 and m["mae"] == 0 and m["pearson"] == pytest.approx(1.0)
    days = C.complete_days(joined, "Europe/Brussels")
    assert days == [date(2023, 1, d) for d in range(17, 23)]          # Jan 16 local starts 23:00 UTC on the 15th
    daily, cks = C.daily_rows(joined, days, representative_specs(), ["test"])
    assert all(c.passed for c in cks if c.severity == "blocking")
    week = C.summarise(daily)
    assert week["capture"].to_list() == pytest.approx([1.0] * week.height)
    assert week["model_margin_ratio"].to_list() == pytest.approx([1.0] * week.height)


def test_wrong_model_is_measured_and_never_beats_perfect_foresight(de):
    es = observed("ES", date(2023, 1, 15), 9)
    joined, checks = C.join_zone(as_model(es, "DE00"), de, "DE_LU", "DE00", FIRST, 168)
    assert all(c.passed for c in checks)
    m = C.hourly_metrics(joined)
    assert m["mae"] > 0 and -1 <= m["pearson"] <= 1
    daily, _ = C.daily_rows(joined, C.complete_days(joined, "Europe/Brussels"), representative_specs(), ["test"])
    for r in daily.iter_rows(named=True):
        assert r["margin_model_decided"] <= r["margin_perfect_observed"] + 1e-6


def test_missing_model_hour_unknown_bus_and_nan_fail(de):
    model = as_model(de, "DE00")
    _, checks = C.join_zone(model.filter(pl.col("interval_start_utc") != FIRST + timedelta(hours=5)),
                            de, "DE_LU", "DE00", FIRST, 168)
    assert not {c.check_name: c.passed for c in checks}["model_hours_complete"]
    joined, checks = C.join_zone(model, de, "DE_LU", "SE03", FIRST, 168)
    assert joined.is_empty() and not {c.check_name: c.passed for c in checks}["model_bus_present"]
    bad = model.with_columns(pl.when(pl.col("interval_start_utc") == FIRST).then(float("nan"))
                             .otherwise(pl.col("price")).alias("price"))
    _, checks = C.join_zone(bad, de, "DE_LU", "DE00", FIRST, 168)
    assert not {c.check_name: c.passed for c in checks}["model_hours_complete"]


def test_dst_day_counts_23_hours():
    spring = observed("DE_LU", date(2023, 3, 25), 3)
    first = datetime(2023, 3, 24, 23, tzinfo=timezone.utc)
    joined, checks = C.join_zone(as_model(spring, "DE00"), spring, "DE_LU", "DE00", first, 71)
    assert all(c.passed for c in checks)
    days = C.complete_days(joined, "Europe/Brussels")
    assert date(2023, 3, 26) in days
    assert joined.filter(pl.col("local_date") == date(2023, 3, 26)).height == 23


def test_parse_export_keeps_blank_as_null():
    df = C.parse_export([{"snapshot_utc": "2023-01-16T00:00:00", "bus": "DE00", "price": ""}])
    assert df["price"].null_count() == 1 and str(df["interval_start_utc"].dtype) == "Datetime(time_unit='us', time_zone='UTC')"


def test_masked_hours_leave_every_metric_and_take_their_day_out(de):
    # Mask the real ENTSO-E 2023-01-18 09:00 UTC hour (a hypothetical estimated input) in a real join.
    joined, _ = C.join_zone(as_model(de, "DE00"), de, "DE_LU", "DE00", FIRST, 168)
    hour = datetime(2023, 1, 18, 9, tzinfo=timezone.utc)
    mask = C.load_mask({"hours_utc": [{"country": "FR", "utc": "2023-01-18 09:00:00"}]})
    assert mask == {hour}
    kept, n = C.apply_mask(joined, mask)
    assert n == 1 and kept.height == 167 and hour not in kept["interval_start_utc"].to_list()
    assert C.hourly_metrics(kept)["hours"] == 167
    days = C.complete_days(kept, "Europe/Brussels")
    assert date(2023, 1, 18) not in days and len(days) == 5
    same, n0 = C.apply_mask(joined, set())
    assert n0 == 0 and same.height == 168
    with pytest.raises(ValueError):
        C.load_mask({"hours": []})


def test_daily_checks_are_aggregated_over_days_not_one_per_day(de):
    # A year of per-day check records exceeded the control plane's 1 MiB body; one per kind now.
    joined, _ = C.join_zone(as_model(de, "DE00"), de, "DE_LU", "DE00", FIRST, 168)
    days = C.complete_days(joined, "Europe/Brussels")
    _, checks = C.daily_rows(joined, days, representative_specs(), ["x"])
    names = [c.check_name for c in checks]
    assert len(names) == len(set(names)) and len(names) < 30
    assert all(c.metrics["days_checked"] == len(days) for c in checks)
    assert all(c.passed == (c.metrics["results_failed"] == 0) for c in checks)


def test_2025_compare_stops_at_the_last_hourly_hour_and_never_takes_15_minute_prices():
    # Real DE_LU prices: hourly through local 2025-09-30, 15-minute from 2025-10-01 (22:00 UTC on 09-30).
    # The model side is the hourly observed prices relabelled (plumbing only, no model claim).
    obs = observed("DE_LU", date(2025, 9, 29), 4, any_attempt=True)
    first = datetime(2025, 9, 29, 0, tzinfo=timezone.utc)
    hourly = obs.filter(pl.col("interval_minutes") == 60)
    assert obs.filter(pl.col("interval_minutes") == 15)["interval_start_utc"].min() == datetime(2025, 9, 30, 22, tzinfo=timezone.utc)
    joined, checks = C.join_zone(as_model(hourly, "DE00"), obs, "DE_LU", "DE00", first, 46)   # ..09-30 21:00 UTC
    assert all(c.passed for c in checks)
    assert date(2025, 9, 30) in C.complete_days(joined, "Europe/Brussels")
    # One hour further reaches the 15-minute prices: refused, never averaged into hours.
    _, checks = C.join_zone(as_model(hourly, "DE00"), obs, "DE_LU", "DE00", first, 47)
    assert not {c.check_name: c.passed for c in checks}["observed_hours_complete"]
