"""`sim_perfect_entsoe_daily`: perfect-foresight battery runs per ENTSO-E zone and local day (C3).

Why it exists: the index's upper band. For each zone and day it runs the representative 1h/2h/4h
batteries (config/assets/representative/, ADR-C02) on the day's actual prices and writes
gold.sim_dispatch__entsoe_<zone> (per interval) and gold.sim_daily__entsoe_<zone> (per spec).
Inputs: current silver prices only, read only if the bytes match the pointer's hash. A missing
day waits while recent (registry entsoe.simulation), then blocks; nothing is substituted.
Who calls it: defs/__init__.py; Atlas schedule and backfill (registered only once every worker
knows this pipeline), tests, `make demo-c3`.
Data use: development, testing and internal research only (docs/data/sources/entsoe.md).
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from atlas_pipelines.core import config
from atlas_pipelines.core.markets import Market
from atlas_pipelines.core.pipeline import Pipeline, TaskDef
from atlas_pipelines.core.task import CheckResult, RetryableTaskError, TaskContext
from atlas_pipelines.defs.eia import _verified_input, _write_gold
from atlas_pipelines.defs.sim_spreads import simulation_section
from atlas_pipelines.sim import run
from atlas_pipelines.sim.battery import load_spec

CODE_VERSION = "sim_perfect-1"


def representative_specs(root: Path | None = None) -> list:
    root = root or config.REPO_ROOT / "config" / "assets" / "representative"
    specs = [load_spec(p) for p in sorted(Path(root).glob("*.yaml"))]
    if not specs:
        raise ValueError(f"no representative specs in {root}")
    return specs


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def make_perfect_task(market: Market, zone: str, *, now: Callable[[], datetime] = _utcnow,
                      specs: list | None = None) -> TaskDef:
    sec = simulation_section(market)
    specs = specs or representative_specs()
    slug = zone.lower()
    source = f"silver.power_prices__{market.id}_{slug}"
    out = {k: f"{k}__{market.id}_{slug}" for k in ("sim_dispatch", "sim_daily")}

    def build(ctx: TaskContext):
        day = date.fromisoformat(ctx.partition_key)
        silver, digest, bad = _verified_input(ctx, source)
        if bad:
            return [], [bad]
        if silver is None:
            wait_until = market.day_bounds_utc(day)[1] + timedelta(hours=float(sec["input_wait_hours_from_day_end"]))
            if now() < wait_until:
                raise RetryableTaskError("source_not_ready", f"sim perfect {zone} {day}: waiting for {source}", retry_after_s=1800)
            return [], [CheckResult("inputs_current", "blocking", False, {"missing": [source]})]
        dispatch, daily, checks = run.run_day(silver, silver, specs, "perfect", day, len(market.intervals("DAM", day)), [digest])
        if any(c.severity == "blocking" and not c.passed for c in checks):
            return [], checks
        return [_write_gold(ctx, dispatch, out["sim_dispatch"], "sim_dispatch-1", CODE_VERSION),
                _write_gold(ctx, daily, out["sim_daily"], "sim_daily-1", CODE_VERSION)], checks

    return TaskDef(f"sim_perfect_{slug}", build, asset_outputs=tuple(f"gold.{v}" for v in out.values()), max_attempts=8,
                   retry={"initial_interval_seconds": 300, "backoff_coefficient": 2, "max_interval_seconds": 3600})


def perfect_pipelines(registry: dict[str, Market], **task_kwargs) -> list[Pipeline]:
    market = registry.get("entsoe")
    if market is None or "simulation" not in ((market.raw or {}).get("entsoe") or {}):
        return []
    return [Pipeline("sim_perfect_entsoe_daily", market.timezone,
                     tuple(make_perfect_task(market, z, **task_kwargs) for z in market.zones),
                     description="C3 perfect-foresight battery runs, 1h/2h/4h representative specs (internal research only)")]
