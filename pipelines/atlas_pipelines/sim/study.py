"""Custom battery studies: one spec (or a sweep of variants) on one zone and date range (C6).

Why it exists: the revenue-study tool (PHASE_C_PLAN.md §6, C6). The same engine as the index
(sim/harness.run_all: perfect foresight + naive realistic, point-in-time gated), run on request
for a user's spec, without Atlas scheduling. Writes daily.parquet, monthly.parquet and summary.md.
Who calls it: `python -m atlas_pipelines sim run ...` (cli.py), tests.
Invariants: every variant is a validated BatterySpec (an impossible sweep value fails before any
solve); a day without complete prices is skipped and counted, never filled; outputs are internal
unless the caller passed the publishing gate (sim/publishing.require_public).
Not in this slice: the rolling 48-hour horizon (owner Q3 allows it for custom runs only); it is a
different optimisation model and comes as its own step.
"""

from __future__ import annotations

import itertools
from collections.abc import Callable
from dataclasses import replace
from datetime import date, timedelta
from pathlib import Path

import polars as pl

from atlas_pipelines.sim import harness
from atlas_pipelines.sim.battery import BatterySpec, from_dict
from atlas_pipelines.sim.forecasters.base import PriceHistory, gate_closure

SWEEP_FIELDS = {"duration": "duration_h", "rte": "round_trip_efficiency", "cycles": "max_cycles_per_day",
                "power": "power_mw", "hurdle": "min_spread_per_mwh"}


def parse_sweep(items: list[str]) -> dict[str, list[float]]:
    """["duration=1,2,4", "rte=0.85,0.88"] → {"duration_h": [1, 2, 4], "round_trip_efficiency": [...]}."""
    out = {}
    for item in items:
        key, _, values = item.partition("=")
        if key not in SWEEP_FIELDS or not values:
            raise ValueError(f"sweep item {item!r}: use one of {sorted(SWEEP_FIELDS)}=v1,v2,...")
        out[SWEEP_FIELDS[key]] = [float(v) for v in values.split(",")]
    return out


def variants(base: BatterySpec, sweep: dict[str, list[float]]) -> list[BatterySpec]:
    """Every combination, each re-validated; spec_id names the values that differ from the base."""
    if not sweep:
        return [base]
    keys = sorted(sweep)
    specs = []
    for combo in itertools.product(*(sweep[k] for k in keys)):
        change = dict(zip(keys, combo))
        if "power_mw" in change:
            change["grid_limit_mw"] = change["power_mw"]
        short = {v: k for k, v in SWEEP_FIELDS.items()}
        tag = "-".join(f"{short[k]}{v:g}" for k, v in zip(keys, combo))
        specs.append(from_dict({**base.__dict__, **change, "spec_id": f"{base.spec_id}[{tag}]"}, f"sweep {tag}"))
    return specs


def run_study(specs: list[BatterySpec], zone: str, first: date, last: date, load: Callable[[date], pl.DataFrame | None],
              ids: dict[str, str], market, forecasters, known_at) -> tuple[pl.DataFrame, list[str]]:
    """Daily rows for every variant and foresight; returns (daily, skipped days with reasons)."""
    frames, skipped = [], []
    gate = market.product("DAM").gate_closure_local
    d = first
    while d <= last:
        actual = load(d)
        if actual is None:
            skipped.append(f"{d}: no complete price day")
        else:
            history = PriceHistory(load, known_at, gate_closure(d, gate, market.tz))
            _, daily, checks = harness.run_all(actual, specs, forecasters, history, d, len(market.intervals("DAM", d)),
                                               market.tz, ids)
            bad = [c.check_name for c in checks if c.severity == "blocking" and not c.passed]
            if bad:
                skipped.append(f"{d}: blocked by {bad}")
            else:
                frames.append(daily)
        d += timedelta(days=1)
    return (pl.concat(frames) if frames else pl.DataFrame()), skipped


def monthly(daily: pl.DataFrame, specs: list[BatterySpec]) -> pl.DataFrame:
    power = {s.spec_id: s.power_mw for s in specs}
    if daily.is_empty():
        return pl.DataFrame()
    # Capture compares like with like: perfect foresight's revenue on the SAME days the row has.
    perf_day = daily.filter(pl.col("foresight") == "perfect").select("spec_id", "local_date", pl.col("revenue").alias("perfect_same_day"))
    m = (daily.join(perf_day, on=["spec_id", "local_date"], how="left")
         .with_columns(pl.col("local_date").dt.truncate("1mo").alias("month"))
         .group_by("spec_id", "foresight", "month")
         .agg(pl.col("revenue").sum(), pl.col("perfect_same_day").sum(), pl.col("cycles").mean().alias("mean_cycles"),
              pl.len().alias("days"))
         .with_columns(pl.col("spec_id").replace_strict(power, return_dtype=pl.Float64).alias("power_mw")))
    return (m.with_columns((pl.col("revenue") / pl.col("power_mw")).alias("revenue_per_mw"),
                           (pl.col("revenue") / pl.col("power_mw") / pl.col("days") * 365).alias("annualised_per_mw"),
                           (pl.col("revenue") / pl.col("perfect_same_day")).alias("capture_ratio"))
            .drop("perfect_same_day").sort("spec_id", "month", "foresight"))


def write(out_dir: Path, daily: pl.DataFrame, month: pl.DataFrame, specs: list[BatterySpec], zone: str,
          first: date, last: date, skipped: list[str], public: bool) -> Path:
    out_dir.mkdir(parents=True, exist_ok=True)
    daily.write_parquet(out_dir / "daily.parquet")
    month.write_parquet(out_dir / "monthly.parquet")
    lines = [f"# Battery revenue study: {zone}, {first} to {last}", "",
             "**" + ("Public: publishing gate passed for this zone." if public else
                     "Internal: not for distribution (ENTSO-E-derived; publishing gate not passed).") + "**", "",
             "Day-ahead arbitrage only; simulated price-taker; perfect foresight is an upper bound; realistic rows "
             "decide on a forecast known at gate closure (D-1 12:00) and are paid at actual prices. Methodology vbi-0 (draft).", "",
             "## Monthly revenue per MW", "",
             "| spec | month | foresight | days | EUR/MW | EUR/MW-yr | mean cycles/day | capture |", "|---|---|---|---|---|---|---|---|"]
    for r in month.iter_rows(named=True):
        cap = f"{r['capture_ratio']:.1%}" if r["capture_ratio"] is not None else "-"
        lines.append(f"| {r['spec_id']} | {r['month']:%Y-%m} | {r['foresight']} | {r['days']} | {r['revenue_per_mw']:.2f} | "
                     f"{r['annualised_per_mw']:.0f} | {r['mean_cycles']:.2f} | {cap} |")
    lines += ["", "## Assumptions", "", "| spec | power MW | duration h | RTE (on charge) | cycles/day | SoC start/end | hurdle |",
              "|---|---|---|---|---|---|---|"]
    for s in specs:
        lines.append(f"| {s.spec_id} | {s.power_mw:g} | {s.duration_h:g} | {s.round_trip_efficiency:g} | {s.max_cycles_per_day:g} | "
                     f"{s.soc_start_frac:.0%}/{s.soc_end_frac:.0%} | {s.min_spread_per_mwh:g} |")
    lines += ["", f"## Days skipped ({len(skipped)})", ""] + [f"- {x}" for x in skipped[:50]]
    (out_dir / "summary.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    return out_dir / "summary.md"
