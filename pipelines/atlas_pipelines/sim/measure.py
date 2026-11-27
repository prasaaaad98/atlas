"""C7 measurements: solver throughput and MILP-fallback share per zone, on real local days.

Why it exists: PHASE_C_PLAN.md C7 asks for measured solves per second and the MILP fallback share
by zone (docs/measurements/phase-c.md). This times `solve_day` on actual prices (the perfect-
foresight solve; realistic solves are the same model on forecast prices) outside Atlas: it is a
compute measurement, not the Atlas backfill time, which is measured from attempt timestamps.
Who calls it: `python -m atlas_pipelines sim measure` (cli.py).
Rule (CLAUDE.md): results are reported with the machine, the data range and the method; nothing
here is a claim about other hardware.
"""

from __future__ import annotations

import os
import platform
import time
from datetime import date

import polars as pl

from atlas_pipelines.sim import solver
from atlas_pipelines.sim.optimise import solve_day


def machine() -> str:
    return (f"{platform.system()} {platform.release()}, {platform.processor() or platform.machine()}, "
            f"{os.cpu_count()} logical CPUs, Python {platform.python_version()}, {solver.version()} (threads=1)")


def measure(zones: list[str], days_by_zone: dict[str, list[date]], load, specs) -> pl.DataFrame:
    """One row per (zone, day, spec): intervals, solve ms, MILP fallback, status."""
    rows = []
    for zone in zones:
        for d in sorted(days_by_zone.get(zone, [])):
            df = load(zone, d)
            if df is None:
                continue
            df = df.sort("interval_start_utc")
            prices, minutes = df["price"].to_list(), df["interval_minutes"].to_list()
            for spec in specs:
                t0 = time.perf_counter()
                sch = solve_day(prices, minutes, spec)
                rows.append({"zone": zone, "local_date": d, "spec_id": spec.spec_id, "intervals": len(prices),
                             "solve_ms": (time.perf_counter() - t0) * 1000, "used_milp": sch.used_milp,
                             "status": sch.status})
    return pl.DataFrame(rows) if rows else pl.DataFrame()


def summary(df: pl.DataFrame) -> pl.DataFrame:
    """Per zone and resolution: days, solves, solves/s (single thread), p50/p95 ms, MILP share."""
    if df.is_empty():
        return df
    return (df.with_columns(pl.when(pl.col("intervals") > 50).then(pl.lit("15 min")).otherwise(pl.lit("60 min"))
                            .alias("resolution"))
            .group_by("zone", "resolution")
            .agg(pl.col("local_date").min().alias("first"), pl.col("local_date").max().alias("last"),
                 pl.col("local_date").n_unique().alias("days"), pl.len().alias("solves"),
                 (pl.len() / (pl.col("solve_ms").sum() / 1000)).alias("solves_per_s"),
                 pl.col("solve_ms").median().alias("p50_ms"), pl.col("solve_ms").quantile(0.95).alias("p95_ms"),
                 pl.col("used_milp").mean().alias("milp_share"), (pl.col("status") != "optimal").sum().alias("not_optimal"))
            .sort("zone", "resolution"))
