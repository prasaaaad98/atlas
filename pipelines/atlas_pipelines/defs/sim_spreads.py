"""`spread_index_entsoe_daily`: one `spread_index_<zone>` task per ENTSO-E zone and local day (C2).

Why it exists: builds gold.spread_index__entsoe_<zone> (TB1/TB2/TB4) from the CURRENT silver
day-ahead prices only (no source request, no limit key), separately from prices_entsoe_daily so
the price pipeline's definition (and any backfill running on it) is untouched. The input is read
only if its bytes match the pointer's hash. A missing silver day is retried while recent
(registry entsoe.simulation.input_wait_hours_from_day_end), then blocks; nothing is substituted.
Who calls it: defs/__init__.py; schedule and backfill on Atlas (registered only once every worker
runs code that knows this pipeline: an old worker fails an unknown task permanently).
Data use: development, testing and internal research only (docs/data/sources/entsoe.md).
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import date, datetime, timedelta, timezone

from atlas_pipelines.core.markets import Market
from atlas_pipelines.core.pipeline import Pipeline, TaskDef
from atlas_pipelines.core.task import CheckResult, RetryableTaskError, TaskContext
from atlas_pipelines.defs.eia import _verified_input, _write_gold
from atlas_pipelines.sim import spreads

CODE_VERSION = "sim_spreads-1"


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def simulation_section(market: Market) -> dict:
    sec = ((market.raw or {}).get(market.id) or {}).get("simulation") or {}
    for k in ("publishing_lag_days", "input_wait_hours_from_day_end"):
        if not isinstance(sec.get(k), (int, float)):
            raise ValueError(f"{market.source_file}: {market.id}.simulation.{k} missing")
    return sec


def make_spread_task(market: Market, zone: str, *, now: Callable[[], datetime] = _utcnow) -> TaskDef:
    sec = simulation_section(market)
    slug = zone.lower()
    source = f"silver.power_prices__{market.id}_{slug}"
    out = f"spread_index__{market.id}_{slug}"

    def build(ctx: TaskContext):
        day = date.fromisoformat(ctx.partition_key)
        silver, digest, bad = _verified_input(ctx, source)
        if bad:
            return [], [bad]
        if silver is None:
            wait_until = market.day_bounds_utc(day)[1] + timedelta(hours=float(sec["input_wait_hours_from_day_end"]))
            if now() < wait_until:
                raise RetryableTaskError("source_not_ready", f"spread index {zone} {day}: waiting for {source}",
                                         retry_after_s=1800)
            return [], [CheckResult("inputs_current", "blocking", False, {"missing": [source]})]
        cur = ctx.resolve_input(source, ctx.partition_key)
        df, checks = spreads.compute(silver, day, len(market.intervals("DAM", day)), market.tz, cur["uri"], digest)
        if any(c.severity == "blocking" and not c.passed for c in checks):
            return [], checks
        return [_write_gold(ctx, df, out, "spread_index-1", CODE_VERSION)], checks

    return TaskDef(f"spread_index_{slug}", build, asset_outputs=(f"gold.{out}",), max_attempts=8,
                   retry={"initial_interval_seconds": 300, "backoff_coefficient": 2, "max_interval_seconds": 3600})


def spread_pipelines(registry: dict[str, Market], **task_kwargs) -> list[Pipeline]:
    market = registry.get("entsoe")
    if market is None or "simulation" not in ((market.raw or {}).get("entsoe") or {}):
        return []
    return [Pipeline("spread_index_entsoe_daily", market.timezone,
                     tuple(make_spread_task(market, z, **task_kwargs) for z in market.zones),
                     description="C2 top-bottom spread indices TB1/TB2/TB4 from current silver prices (internal research only)")]
