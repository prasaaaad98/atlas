"""`index_entsoe_monthly`: the virtual-battery index per ENTSO-E zone and month (C5).

Why it exists: builds gold.index_daily__entsoe_<zone> and gold.index_monthly__entsoe_<zone>
(partition = YYYY-MM-01) from gold.sim_daily (the month and the 90 days before it, for the lower-band
rule) and silver.fx_rates__ecb_usd_eur (this month and the previous one, for the latest-earlier rate).
Every input is read only if its bytes match its pointer's hash; a changed file blocks. Missing sim
days stay missing (complete = false); re-running after more days arrive rebuilds the month.
Versioning (ADR-C05): every row carries methodology_version; Atlas keeps every earlier
materialization, so old versions stay reproducible.
Who calls it: defs/__init__.py; Atlas schedule/backfill (once every worker knows it), tests, demo-c5.
"""

from __future__ import annotations

from datetime import date, timedelta

import polars as pl

from atlas_pipelines.core.hashing import sha256_file
from atlas_pipelines.core.lake import absolute_path
from atlas_pipelines.core.markets import Market
from atlas_pipelines.core.pipeline import Pipeline, TaskDef
from atlas_pipelines.core.schemas import FX_RATES, SIM_DAILY
from atlas_pipelines.core.task import CheckResult, TaskContext
from atlas_pipelines.defs.eia import _write_gold
from atlas_pipelines.defs.fx_ecb import DATASET as FX_DATASET
from atlas_pipelines.defs.sim_entsoe import representative_specs
from atlas_pipelines.sim import index

CODE_VERSION = "sim_index-1"


def make_index_task(market: Market, zone: str, specs: list | None = None) -> TaskDef:
    specs = specs or representative_specs()
    power = {s.spec_id: s.power_mw for s in specs}
    slug = zone.lower()
    sim_asset, fx_asset = f"gold.sim_daily__{market.id}_{slug}", f"silver.{FX_DATASET}"
    out = {k: f"{k}__{market.id}_{slug}" for k in ("index_daily", "index_monthly")}

    def build(ctx: TaskContext):
        month = date.fromisoformat(ctx.partition_key)
        if month.day != 1:
            return [], [CheckResult("partition_is_a_month", "blocking", False, {"partition": ctx.partition_key})]
        tampered, frames = [], {"sim": [], "fx": []}

        def read(asset, key, kind):
            cur = ctx.resolve_input(asset, key)
            if cur is None:
                return
            path = absolute_path(ctx.lake_root, cur["uri"])
            if sha256_file(path) != cur["content_hash"]:
                tampered.append({"asset": asset, "partition": key})
                return
            frames[kind].append(pl.read_parquet(path))

        first = month - timedelta(days=index.WINDOW_DAYS)
        for d in (first + timedelta(days=i) for i in range((index.month_days(month)[-1] - first).days + 1)):
            read(sim_asset, d.isoformat(), "sim")
        prev = (month - timedelta(days=1)).replace(day=1)
        for m in (prev, month):
            read(fx_asset, m.isoformat(), "fx")
        if tampered:
            return [], [CheckResult("input_hash_matches_pointer", "blocking", False, {"inputs": tampered[:20]})]
        sim = pl.concat(frames["sim"]) if frames["sim"] else pl.DataFrame(schema={c: t for c, (t, _) in SIM_DAILY.items()})
        rates = pl.concat(frames["fx"]) if frames["fx"] else pl.DataFrame(schema={c: t for c, (t, _) in FX_RATES.items()})
        daily, monthly, checks = index.build(sim, rates, market.product("DAM").canonical_market, zone, month, power)
        checks.append(CheckResult("sim_days_found", "warn", sim.filter(pl.col("local_date") >= month).height > 0,
                                  {"sim_partitions_read": len(frames["sim"]), "fx_months_read": len(frames["fx"])}))
        if any(c.severity == "blocking" and not c.passed for c in checks):
            return [], checks
        return [_write_gold(ctx, daily, out["index_daily"], "index_daily-1", CODE_VERSION),
                _write_gold(ctx, monthly, out["index_monthly"], "index_monthly-1", CODE_VERSION)], checks

    return TaskDef(f"index_{slug}", build, asset_outputs=tuple(f"gold.{v}" for v in out.values()), max_attempts=4,
                   retry={"initial_interval_seconds": 300, "backoff_coefficient": 2, "max_interval_seconds": 3600})


def index_pipelines(registry: dict[str, Market]) -> list[Pipeline]:
    market = registry.get("entsoe")
    if market is None or "simulation" not in ((market.raw or {}).get("entsoe") or {}):
        return []
    return [Pipeline("index_entsoe_monthly", market.timezone, tuple(make_index_task(market, z) for z in market.zones),
                     description="C5 virtual-battery index per zone and month: bands, EUR/USD, completeness (internal)")]
