"""`features_entsoe_daily`: point-in-time feature frames per ENTSO-E zone and delivery day (D1).

Why it exists: builds gold.features__entsoe_<zone> (partition = delivery day D) for backtests,
from CURRENT silver only (prices for D-7..D-1, the load forecast for D, the calendar year). Every
input is read only if its bytes match its pointer's hash, and every value passes the availability
gate (forecast/availability.py): a value known after as_of makes the build fail (blocking
`point_in_time`); nothing is written. Missing inputs stay null and are listed in a warn check.
Mode "history" (rule-based availability). Live shadow frames (D8) use mode "live" with first-seen times.
Who calls it: defs/__init__.py; Atlas backfills once every worker runs code that knows it.
Data use: internal research only (ENTSO-E, docs/data/sources/entsoe.md).
"""

from __future__ import annotations

from datetime import date

import polars as pl

from atlas_pipelines.core.hashing import sha256_file
from atlas_pipelines.core.lake import absolute_path
from atlas_pipelines.core.markets import Market
from atlas_pipelines.core.pipeline import Pipeline, TaskDef
from atlas_pipelines.core.schemas import FEATURES, schema_check
from atlas_pipelines.core.task import CheckResult, TaskContext
from atlas_pipelines.defs.eia import _write_gold
from atlas_pipelines.forecast import features as F
from atlas_pipelines.forecast.availability import Gate, LeakageError, Unavailable, load_rules

CODE_VERSION = "features_entsoe-1"


def make_features_task(market: Market, zone: str, rules: dict | None = None, mode: str = "history") -> TaskDef:
    rules = rules or load_rules()
    slug = zone.lower()
    assets = {"prices": f"silver.power_prices__{market.id}_{slug}", "demand": f"silver.demand__{market.id}_{slug}",
              "calendar": f"silver.calendar__{market.id}"}
    out = f"features__{market.id}_{slug}"

    def build(ctx: TaskContext):
        day = date.fromisoformat(ctx.partition_key)
        tampered: list[dict] = []

        def loader(asset_kind: str, key_of=lambda d: d.isoformat()):
            def load(d: date):
                cur = ctx.resolve_input(assets[asset_kind], key_of(d))
                if cur is None:
                    return None
                path = absolute_path(ctx.lake_root, cur["uri"])
                digest = sha256_file(path)
                if digest != cur["content_hash"]:
                    tampered.append({"asset": assets[asset_kind], "partition": key_of(d)})
                    return None
                return pl.read_parquet(path), digest
            return load

        gate = Gate(rules, market, zone, day, mode)
        try:
            ff = F.build_frame(market, zone, day, gate, loader("prices"), loader("demand"),
                               loader("calendar", lambda d: f"{d.year}-01-01"))
        except (LeakageError, Unavailable) as e:
            return [], [CheckResult("point_in_time", "blocking", False, {"error": str(e), "as_of": gate.as_of.isoformat()})]
        checks = [CheckResult("point_in_time", "blocking", True,
                              {"as_of": gate.as_of.isoformat(), "mode": mode, "reads": ff.provenance()}),
                  CheckResult("inputs_present", "warn", not ff.missing, {"missing": ff.missing}),
                  CheckResult("input_hash_matches_pointer", "blocking", not tampered, {"inputs": tampered[:20]}),
                  schema_check(ff.frame, FEATURES, "features"),
                  CheckResult("one_row_per_interval", "blocking", ff.frame.height == len(market.intervals("DAM", day)),
                              {"rows": ff.frame.height})]
        if any(c.severity == "blocking" and not c.passed for c in checks):
            return [], checks
        return [_write_gold(ctx, ff.frame, out, "features-1", CODE_VERSION)], checks

    return TaskDef(f"features_{slug}", build, asset_outputs=(f"gold.{out}",), max_attempts=3,
                   retry={"initial_interval_seconds": 300, "backoff_coefficient": 2, "max_interval_seconds": 3600})


def features_pipelines(registry: dict[str, Market]) -> list[Pipeline]:
    market = registry.get("entsoe")
    if market is None:
        return []
    return [Pipeline("features_entsoe_daily", market.timezone, tuple(make_features_task(market, z) for z in market.zones),
                     description="D1 point-in-time feature frames per zone and delivery day (internal research only)")]


__all__ = ["features_pipelines", "make_features_task"]
