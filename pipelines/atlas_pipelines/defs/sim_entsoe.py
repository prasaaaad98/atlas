"""`sim_entsoe_daily`: battery runs per ENTSO-E zone and local day — perfect foresight and the
naive realistic forecasters (C3 + C4). Replaces C3's sim_perfect_entsoe_daily so that each day's
gold.sim_dispatch / gold.sim_daily partition has exactly one writer.

Why it exists: the index's bands. For each zone and day: the 1h/2h/4h representative batteries on
the actual prices (upper band) and on the persistence and weekday_lag7 forecasts, decided at gate
closure and settled at the actual prices (lower-band candidates; the band rule is applied in C5).
Inputs: current silver prices for D (settlement), D-1 and D-7 (forecasts), each read only if its
bytes match the pointer's hash; a changed file blocks. D missing: waits while recent, then blocks.
D-1/D-7 missing: that forecaster gives no rows (warn), never a substitute.
Point in time: forecasters read through PriceHistory gated at gate closure (registry
gate_closure_local) with the registry's price_known_at rule; a lookahead fails the day.
Who calls it: defs/__init__.py; Atlas schedule/backfill (once every worker knows it), tests, demos.
Data use: development, testing and internal research only (docs/data/sources/entsoe.md).
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import date, datetime, timedelta, timezone

import polars as pl

from atlas_pipelines.core.hashing import sha256_file
from atlas_pipelines.core.lake import absolute_path
from atlas_pipelines.core.markets import Market
from atlas_pipelines.core.pipeline import Pipeline, TaskDef
from atlas_pipelines.core.task import CheckResult, RetryableTaskError, TaskContext
from atlas_pipelines.defs.eia import _write_gold
from atlas_pipelines.defs.sim_spreads import simulation_section
from atlas_pipelines.sim import harness
from atlas_pipelines.sim.battery import load_spec
from atlas_pipelines.sim.forecasters.base import PriceHistory, gate_closure, known_at_rule
from atlas_pipelines.sim.forecasters.naive import NAIVE

CODE_VERSION = "sim_entsoe-1"


def representative_specs(root=None) -> list:
    from pathlib import Path

    from atlas_pipelines.core import config
    root = root or config.REPO_ROOT / "config" / "assets" / "representative"
    specs = [load_spec(p) for p in sorted(Path(root).glob("*.yaml"))]
    if not specs:
        raise ValueError(f"no representative specs in {root}")
    split = [s.spec_id for s in specs if s.efficiency_applied_on != "charge"]
    if split:  # owner Q2: the index puts all losses on charging; `split` is for custom runs only
        raise ValueError(f"representative specs must use efficiency_applied_on: charge, not {split}")
    return specs


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def make_sim_task(market: Market, zone: str, *, now: Callable[[], datetime] = _utcnow, specs: list | None = None,
                  forecasters=NAIVE) -> TaskDef:
    sec = simulation_section(market)
    gate = market.product("DAM").gate_closure_local
    if not gate or not sec.get("price_known_at"):
        raise ValueError(f"{market.source_file}: realistic mode needs gate_closure_local and simulation.price_known_at")
    known_at = known_at_rule(sec["price_known_at"], market.tz)
    specs = specs or representative_specs()
    slug = zone.lower()
    source = f"silver.power_prices__{market.id}_{slug}"
    out = {k: f"{k}__{market.id}_{slug}" for k in ("sim_dispatch", "sim_daily")}

    def build(ctx: TaskContext):
        day = date.fromisoformat(ctx.partition_key)
        ids, tampered = {}, []

        def load(d: date) -> pl.DataFrame | None:
            cur = ctx.resolve_input(source, d.isoformat())
            if cur is None:
                return None
            path = absolute_path(ctx.lake_root, cur["uri"])
            digest = sha256_file(path)
            if digest != cur["content_hash"]:
                tampered.append({"day": d.isoformat(), "uri": cur["uri"]})
                return None
            ids[d.isoformat()] = digest
            return pl.read_parquet(path)

        actual = load(day)
        if tampered:
            return [], [CheckResult("input_hash_matches_pointer", "blocking", False, {"inputs": tampered})]
        if actual is None:
            wait_until = market.day_bounds_utc(day)[1] + timedelta(hours=float(sec["input_wait_hours_from_day_end"]))
            if now() < wait_until:
                raise RetryableTaskError("source_not_ready", f"sim {zone} {day}: waiting for {source}", retry_after_s=1800)
            return [], [CheckResult("inputs_current", "blocking", False, {"missing": [source]})]
        history = PriceHistory(load, known_at, gate_closure(day, gate, market.tz))
        dispatch, daily, checks = harness.run_all(actual, specs, forecasters, history, day,
                                                  len(market.intervals("DAM", day)), market.tz, ids)
        if tampered:
            checks.append(CheckResult("input_hash_matches_pointer", "blocking", False, {"inputs": tampered}))
        if any(c.severity == "blocking" and not c.passed for c in checks):
            return [], checks
        return [_write_gold(ctx, dispatch, out["sim_dispatch"], "sim_dispatch-1", CODE_VERSION),
                _write_gold(ctx, daily, out["sim_daily"], "sim_daily-2", CODE_VERSION)], checks

    return TaskDef(f"sim_{slug}", build, asset_outputs=tuple(f"gold.{v}" for v in out.values()), max_attempts=8,
                   retry={"initial_interval_seconds": 300, "backoff_coefficient": 2, "max_interval_seconds": 3600})


def sim_pipelines(registry: dict[str, Market], **task_kwargs) -> list[Pipeline]:
    market = registry.get("entsoe")
    if market is None or "simulation" not in ((market.raw or {}).get("entsoe") or {}):
        return []
    return [Pipeline("sim_entsoe_daily", market.timezone,
                     tuple(make_sim_task(market, z, **task_kwargs) for z in market.zones),
                     description="C3+C4 battery runs: perfect foresight + persistence + weekday_lag7, 1h/2h/4h (internal research only)")]
