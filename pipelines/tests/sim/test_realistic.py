"""C4 realistic mode: point-in-time guard, forecast placement rules, harness. Real ENTSO-E days
(local-only fixtures; skip in CI). No network.

The saved fixtures hold no two consecutive days, so harness tests feed a chosen real day as the
forecaster's source through the history loader (stated in each test); the day-to-day pairing of
real consecutive days is exercised by the pipeline on the lake (C4 Atlas runs, demo-c4).
"""

from datetime import date, datetime, timedelta, timezone

import polars as pl
import pytest

from atlas_pipelines.sim import harness
from atlas_pipelines.sim.forecasters.base import LookaheadError, PriceHistory, gate_closure, known_at_rule, map_to_day
from atlas_pipelines.sim.forecasters.naive import NAIVE, PERSISTENCE, Lagged
from atlas_pipelines.defs.sim_entsoe import representative_specs
from sim_helpers import M, PRICE_DAYS, price_day, silver_of

pytestmark = pytest.mark.skipif(not PRICE_DAYS, reason="ENTSO-E price fixtures are local-only")
TZ = M.tz
KNOWN = known_at_rule("delivery_day_start_local", TZ)
SPECS = representative_specs()


def test_gate_closure_and_known_at():
    assert gate_closure(date(2026, 11, 18), "12:00", TZ) == datetime(2026, 11, 17, 11, 0, tzinfo=timezone.utc)
    assert gate_closure(date(2026, 3, 29), "12:00", TZ) == datetime(2026, 3, 28, 11, 0, tzinfo=timezone.utc)  # CET
    assert KNOWN(date(2026, 11, 17)) < gate_closure(date(2026, 11, 18), "12:00", TZ) < KNOWN(date(2026, 11, 18))


def test_history_refuses_the_delivery_day_itself():
    """Failure case: at gate closure on D-1, D's prices are unknown; asking for them raises."""
    day = date(2026, 11, 18)
    h = PriceHistory(lambda d: None, KNOWN, gate_closure(day, "12:00", TZ))
    h.day(day - timedelta(days=1))  # D-1: allowed
    with pytest.raises(LookaheadError):
        h.day(day)


def starts_of(path):
    s, _, _ = silver_of(path)
    s = s.sort("interval_start_utc")
    return s, s["interval_start_utc"].to_list(), int(s["interval_minutes"][0])


def test_same_resolution_same_clock_time_same_price():
    src, starts, minutes = starts_of(price_day("ES", "2026-11-18"))
    assert map_to_day(src, starts, minutes, TZ) == src["price"].to_list()


def test_switch_week_hourly_source_repeats_over_four_quarter_hours():
    """Owner Q8: a 15-min day forecast from an hourly day (real 2025-09-30, the last hourly day,
    placed on 2026-11-18's quarter-hours)."""
    src, _, _ = starts_of(price_day("DE_LU", "2025-09-30"))
    _, starts, minutes = starts_of(price_day("DE_LU", "2026-11-18"))
    out = map_to_day(src, starts, 15, TZ)
    hourly = {t.astimezone(TZ).hour: p for t, p in zip(src["interval_start_utc"], src["price"])}
    assert len(out) == 96 and out == [hourly[t.astimezone(TZ).hour] for t in starts]


def test_fall_back_target_repeats_the_clock_hour_and_spring_source_fills_hour_two_from_three():
    src, _, _ = starts_of(price_day("SE3", "2026-11-18"))
    _, fall, _ = starts_of(price_day("SE3", "2025-10-26"))         # 100 quarter-hours, 02:xx twice
    out = map_to_day(src, fall, 15, TZ)
    twos = [p for t, p in zip(fall, out) if t.astimezone(TZ).hour == 2]
    assert len(out) == 100 and twos[:4] == twos[4:]
    spring, _, _ = starts_of(price_day("SE3", "2026-03-29"))       # no 02:xx in the source
    _, normal, _ = starts_of(price_day("SE3", "2026-11-18"))
    out = map_to_day(spring, normal, 15, TZ)
    at = {(t.astimezone(TZ).hour, t.astimezone(TZ).minute): p for t, p in zip(spring["interval_start_utc"], spring["price"])}
    assert [p for t, p in zip(normal, out) if t.astimezone(TZ).hour == 2] == [at[(3, m)] for m in (0, 15, 30, 45)]


def run_with_source(actual_path, source_path, forecasters=NAIVE):
    """Harness on real `actual_path`, every forecaster's source day served from real `source_path`."""
    actual, _, day = silver_of(actual_path)
    src, _, _ = silver_of(source_path)
    h = PriceHistory(lambda d: src, KNOWN, gate_closure(day, "12:00", TZ))
    ids = {day.isoformat(): "sha256:actual"} | {(day - timedelta(days=k)).isoformat(): "sha256:src" for k in (1, 7)}
    return harness.run_all(actual, SPECS, forecasters, h, day, len(M.intervals("DAM", day)), TZ, ids), day


def test_forecast_equal_to_actual_earns_exactly_perfect_foresight():
    """Source = the day itself (as if D-1 had D's prices): deciding on the actual prices must give
    perfect foresight's schedule and revenue, row for row."""
    (d, y, checks), _ = run_with_source(price_day("DE_LU", "2026-11-18"), price_day("DE_LU", "2026-11-18"), [PERSISTENCE])
    assert all(c.passed for c in checks if c.severity == "blocking"), [c for c in checks if not c.passed]
    perf = y.filter(pl.col("foresight") == "perfect").drop("foresight", "input_snapshot_ids")
    pers = y.filter(pl.col("foresight") == "persistence").drop("foresight", "input_snapshot_ids")
    assert perf.equals(pers)


def test_realistic_never_beats_perfect_and_settles_at_actual_prices():
    (d, y, checks), _ = run_with_source(price_day("ES", "2026-11-18"), price_day("ES", "2026-03-29"))
    assert all(c.passed for c in checks if c.severity == "blocking"), [c for c in checks if not c.passed]
    assert set(y["foresight"]) == {"perfect", "persistence", "weekday_lag7"}
    perf = dict(zip(y.filter(pl.col("foresight") == "perfect")["spec_id"], y.filter(pl.col("foresight") == "perfect")["revenue"]))
    for r in y.filter(pl.col("foresight") != "perfect").iter_rows(named=True):
        assert r["revenue"] <= perf[r["spec_id"]] + 1e-3
    real = d.filter(pl.col("foresight") == "persistence")
    actual, _, _ = silver_of(price_day("ES", "2026-11-18"))
    assert real["settle_price"].to_list()[:96] == actual.sort("interval_start_utc")["price"].to_list()  # paid at actual


def test_a_forecaster_that_reads_the_delivery_day_fails_the_run():
    """Failure case (plan C4): a lookahead forecaster (lag 0 = D itself) → point_in_time blocks, no rows."""
    (d, y, checks), _ = run_with_source(price_day("SE3", "2026-11-18"), price_day("SE3", "2026-11-18"), [Lagged("cheat", 0)])
    c = next(c for c in checks if c.check_name == "point_in_time")
    assert (c.severity, c.passed) == ("blocking", False) and d.is_empty() and y.is_empty()


def test_missing_source_day_gives_no_rows_for_that_forecaster():
    actual, _, day = silver_of(price_day("ES", "2026-11-18"))
    h = PriceHistory(lambda d: None, KNOWN, gate_closure(day, "12:00", TZ))
    d, y, checks = harness.run_all(actual, SPECS, NAIVE, h, day, 96, TZ, {day.isoformat(): "x"})
    assert set(y["foresight"]) == {"perfect"}
    c = next(c for c in checks if c.check_name == "forecast_inputs_available")
    assert (c.severity, c.passed, c.metrics["missing_forecasters"]) == ("warn", False, ["persistence", "weekday_lag7"])


# --- the sim_entsoe_daily pipeline, local runner -------------------------------------------------

def test_pipeline_without_forecast_sources_publishes_perfect_only_and_records_it(lake):
    from pathlib import Path

    from atlas_pipelines.core.manifest import read_pointer
    from atlas_pipelines.core.pipeline import Pipeline
    from atlas_pipelines.core.runner import run_pipeline
    from atlas_pipelines.defs.sim_entsoe import make_sim_task
    from sim_helpers import put_silver
    _, zone, day = put_silver(lake, price_day("ES", "2026-11-18"))   # D only; D-1 and D-7 absent
    task = make_sim_task(M, zone, now=lambda: datetime(2026, 12, 1, tzinfo=timezone.utc))
    r = run_pipeline(Pipeline("sim_entsoe_daily", "Europe/Brussels", (task,)), str(day), lake)
    assert r.status == "SUCCEEDED", [(t.task, t.error) for t in r.tasks]
    y = pl.read_parquet(Path(lake) / read_pointer(lake, "gold.sim_daily__entsoe_es", str(day))["uri"])
    assert set(y["foresight"]) == {"perfect"} and y.height == 3
    c = {c["check_name"]: c for c in r.tasks[0].checks}["forecast_inputs_available"]
    assert (c["severity"], c["passed"]) == ("warn", False)
