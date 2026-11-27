"""C3 perfect-foresight runs on REAL ENTSO-E day-ahead days (local-only fixtures; skip in CI).

The pipeline writes gold.sim_dispatch (intervals × specs) and gold.sim_daily (one row per spec);
reported revenue equals Σ settle_price·(discharge − charge)·Δt recomputed from the written rows;
a bigger battery never earns less (4h ≥ 2h ≥ 1h: it can copy the smaller one's schedule);
rebuilding is byte-identical; a changed, missing or incomplete input blocks; a schedule that breaks
an invariant blocks. No network.
"""

from dataclasses import replace
from datetime import date, datetime, timezone
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from atlas_pipelines.core.manifest import read_pointer
from atlas_pipelines.core.pipeline import Pipeline
from atlas_pipelines.core.runner import run_pipeline
from atlas_pipelines.defs.sim_entsoe import make_sim_task, representative_specs
from atlas_pipelines.sim import optimise, run
from sim_helpers import M, PRICE_DAYS, price_day, put_silver, silver_of

pytestmark = pytest.mark.skipif(not PRICE_DAYS, reason="ENTSO-E price fixtures are local-only")
SPECS = representative_specs()
NOW = datetime(2026, 12, 1, tzinfo=timezone.utc)


def go(lake, zone, day, now=NOW):
    task = make_sim_task(M, zone, now=lambda: now, forecasters=())  # perfect foresight only (C3 scope)
    return run_pipeline(Pipeline("sim_entsoe_daily", "Europe/Brussels", (task,)), str(day), lake)


def gold(lake, kind, zone, day):
    return pl.read_parquet(Path(lake) / read_pointer(lake, f"gold.{kind}__entsoe_{zone.lower()}", str(day))["uri"])


@pytest.mark.parametrize("path", PRICE_DAYS, ids=[p.stem for p in PRICE_DAYS])
def test_real_day_every_spec(path):
    silver, zone, day = silver_of(path)
    n = len(M.intervals("DAM", day))
    d, y, checks = run.run_day(silver, silver, SPECS, "perfect", day, n, ["sha256:x"])
    assert all(c.passed for c in checks), [c for c in checks if not c.passed]
    assert d.height == n * len(SPECS) and y.height == len(SPECS)
    for r in y.iter_rows(named=True):  # revenue recomputed from the written interval rows
        s = d.filter(pl.col("spec_id") == r["spec_id"])
        recomputed = (s["settle_price"] * (s["discharge_mw"] - s["charge_mw"]) * s["interval_minutes"] / 60).sum()
        assert recomputed == pytest.approx(r["revenue"], abs=1e-3), r["spec_id"]
        assert 0 <= r["revenue"] <= r["upper_bound"] + 1e-4
    rev = dict(zip(y["spec_id"], y["revenue"]))
    assert rev["rep-1h-v1"] <= rev["rep-2h-v1"] + 1e-4 <= rev["rep-4h-v1"] + 2e-4  # a bigger battery never earns less


def test_pipeline_writes_both_tables_byte_identically_on_a_fall_back_day(lake):
    _, zone, day = put_silver(lake, price_day("DE_LU", "2025-10-26"))
    r = go(lake, zone, day)
    assert r.status == "SUCCEEDED", [(t.task, t.error) for t in r.tasks]
    first = {k: read_pointer(lake, f"gold.{k}__entsoe_de_lu", str(day))["content_hash"] for k in ("sim_dispatch", "sim_daily")}
    assert gold(lake, "sim_dispatch", zone, day).height == 100 * 3 and set(gold(lake, "sim_daily", zone, day)["hours_in_day"]) == {25.0}
    assert go(lake, zone, day).status == "SUCCEEDED"
    assert {k: read_pointer(lake, f"gold.{k}__entsoe_de_lu", str(day))["content_hash"] for k in first} == first
    perf = {c["check_name"]: c for c in r.tasks[0].checks}["solver_summary"]["metrics"]
    assert set(perf["specs"]) == {s.spec_id for s in SPECS}  # solve times recorded in checks, not gold


def test_changed_silver_file_blocks(lake):
    f, zone, day = put_silver(lake, price_day("ES", "2026-11-18"))
    pl.read_parquet(f).with_columns(pl.col("price") * 2).write_parquet(f)
    r = go(lake, zone, day)
    assert r.status == "FAILED" and "input_hash_matches_pointer" in r.tasks[0].error
    assert read_pointer(lake, "gold.sim_daily__entsoe_es", str(day)) is None


def test_missing_silver_waits_while_recent_then_blocks(lake):
    t = go(lake, "SE3", date(2026, 11, 18), now=datetime(2026, 11, 19, 6, tzinfo=timezone.utc)).tasks[0]
    assert t.retryable and t.error_class == "source_not_ready"
    assert "inputs_current" in go(lake, "SE3", date(2026, 11, 18)).tasks[0].error


def test_incomplete_day_gives_no_rows():
    silver, _, day = silver_of(price_day("SE3", "2026-11-18"))
    d, y, checks = run.run_day(silver.head(95), silver.head(95), SPECS, "perfect", day, 96, ["x"])
    assert d.is_empty() and y.is_empty() and not checks[0].passed


def test_a_schedule_that_breaks_an_invariant_blocks(monkeypatch):
    """Failure case: the solver returns a schedule charging and discharging in one interval."""
    silver, _, day = silver_of(price_day("ES", "2026-11-18"))
    real = optimise.solve_day

    def broken(prices, minutes, spec):
        s = real(prices, minutes, spec)
        c, d = s.charge_mw.copy(), s.discharge_mw.copy()
        c[0], d[0] = 0.5, 0.5
        return replace(s, charge_mw=c, discharge_mw=d)
    monkeypatch.setattr(optimise, "solve_day", broken)
    _, _, checks = run.run_day(silver, silver, SPECS, "perfect", day, 96, ["x"])
    c = next(c for c in checks if c.check_name == "simulation_invariants")
    assert (c.severity, c.passed) == ("blocking", False) and any("never_both" in p for p in c.metrics["problems"])
