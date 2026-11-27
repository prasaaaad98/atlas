"""`shadow_entsoe_daily` and `shadow_score_entsoe_daily`: the live forecast track record (D8; ADR-D06).

Why it exists: PHASE_D_PLAN.md §6. Every day, before the 12:00 day-ahead gate closure, each launch zone
gets forecasts for tomorrow from the shadow models (naive baselines, LEAR, LightGBM seed 0), written to
gold.forecasts__entsoe_<zone> (partition = delivery day). After the prices are published, scoring
settles them through the Phase C harness into gold.shadow_scores__entsoe_<zone>.
Guards (blocking; nothing is written when one fails):
  - before_gate_closure: the run must start before as_of; late runs and any backfill of a past day
    fail, so the record is never backfilled and a late day stays a miss;
  - not_already_forecast: a delivery day that already has a shadow forecast is never overwritten;
  - point_in_time / input hashes: live-mode features, every input hash-checked.
Atlas: deadline = gate closure (partition start - 720 min, late policy cancel: a run that can't make
gate closure is cancelled, recorded as a deadline miss); freshness on the forecast asset (page).
Schedules: config/schedules/shadow.yaml (11:00 Brussels on D-1; scoring 10:00 on D+1).
Who calls it: defs/__init__.py. Registered only after every worker runs code that knows it (restart).
Data use: internal research only.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import date, datetime, timedelta, timezone

import polars as pl

from atlas_pipelines.core.hashing import sha256_file
from atlas_pipelines.core.lake import absolute_path
from atlas_pipelines.core.markets import Market
from atlas_pipelines.core.pipeline import Pipeline, TaskDef
from atlas_pipelines.core.schemas import FORECASTS, SHADOW_SCORES, schema_check
from atlas_pipelines.core.task import CheckResult, RetryableTaskError, TaskContext
from atlas_pipelines.defs.eia import _write_gold
from atlas_pipelines.defs.sim_entsoe import representative_specs
from atlas_pipelines.forecast import shadow
from atlas_pipelines.forecast.base import naive_models
from atlas_pipelines.forecast.lakeio import LakeReader
from atlas_pipelines.forecast.models.lear import LEAR
from atlas_pipelines.forecast.models.lgbm_q import LGBMQuantile

CODE_VERSION = "shadow_entsoe-1"


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def shadow_models():
    return [*naive_models(), LEAR(), LGBMQuantile(seed=0)]


def make_shadow_task(market: Market, zone: str, *, now: Callable[[], datetime] = _utcnow, models=shadow_models,
                     train_days: int = 1092) -> TaskDef:
    slug = zone.lower()
    out = f"forecasts__{market.id}_{slug}"

    def build(ctx: TaskContext):
        day = date.fromisoformat(ctx.partition_key)
        started = now()
        if ctx.resolve_input(f"gold.{out}", ctx.partition_key) is not None:
            return [], [CheckResult("not_already_forecast", "blocking", False,
                                    {"delivery_date": ctx.partition_key, "rule": "shadow forecasts are never overwritten (ADR-D06)"})]
        reader = LakeReader(ctx.lake_root, market, zone, resolve=ctx.resolve_input)
        try:
            df, info = shadow.forecast_day(market, zone, day, reader, models(), started, train_days=train_days)
        except shadow.TooLate as e:
            return [], [CheckResult("before_gate_closure", "blocking", False, {"error": str(e)})]
        finished = now()
        checks = [CheckResult("before_gate_closure", "blocking", finished < datetime.fromisoformat(info["as_of"]),
                              {"started": started.isoformat(), "finished": finished.isoformat(), "as_of": info["as_of"]}),
                  CheckResult("not_already_forecast", "blocking", True, {}),
                  CheckResult("input_hash_matches_pointer", "blocking", not reader.tampered, {"inputs": reader.tampered[:20]}),
                  CheckResult("point_in_time", "blocking", True, {"mode": "live", "reads": info["reads"]}),
                  CheckResult("models_forecast", "warn", all(v == "ok" for v in info["models"].values()), info["models"]),
                  CheckResult("inputs_present", "warn", not info["missing_inputs"], {"missing": info["missing_inputs"]}),
                  schema_check(df, FORECASTS, "forecasts"),
                  CheckResult("has_forecasts", "blocking", df.height > 0, {"rows": df.height, "train_rows": info["train_rows"]})]
        if any(c.severity == "blocking" and not c.passed for c in checks):
            return [], checks
        return [_write_gold(ctx, df, out, "forecasts-1", CODE_VERSION)], checks

    return TaskDef(f"shadow_{slug}", build, asset_outputs=(f"gold.{out}",), max_attempts=2,
                   retry={"initial_interval_seconds": 60, "backoff_coefficient": 1, "max_interval_seconds": 60})


def make_score_task(market: Market, zone: str, *, now: Callable[[], datetime] = _utcnow, model_ids=None) -> TaskDef:
    slug = zone.lower()
    fc_asset, out = f"gold.forecasts__{market.id}_{slug}", f"shadow_scores__{market.id}_{slug}"
    model_ids = model_ids or [m.model_id for m in shadow_models()]
    specs = representative_specs()

    def build(ctx: TaskContext):
        day = date.fromisoformat(ctx.partition_key)
        reader = LakeReader(ctx.lake_root, market, zone, resolve=ctx.resolve_input)
        actual = reader.prices(day)
        if actual is None:
            if now() < market.day_bounds_utc(day)[1] + timedelta(hours=48):
                raise RetryableTaskError("source_not_ready", f"shadow score {zone} {day}: waiting for prices", retry_after_s=3600)
            return [], [CheckResult("prices_present", "blocking", False, {"day": ctx.partition_key})]
        cur = ctx.resolve_input(fc_asset, ctx.partition_key)
        forecasts, fhash = None, None
        if cur is not None:
            path = absolute_path(ctx.lake_root, cur["uri"])
            fhash = sha256_file(path)
            if fhash != cur["content_hash"]:
                return [], [CheckResult("input_hash_matches_pointer", "blocking", False, {"asset": fc_asset})]
            forecasts = pl.read_parquet(path)
        df, problems = shadow.score_day(market, zone, day, forecasts, fhash, actual[0], specs, model_ids, [actual[1]])
        misses = sorted(set(df.filter(pl.col("status") == "miss")["model_id"].to_list())) if df.height else []
        checks = [CheckResult("forecasts_valid", "blocking", not problems, {"problems": problems}),
                  CheckResult("input_hash_matches_pointer", "blocking", not reader.tampered, {"inputs": reader.tampered[:20]}),
                  CheckResult("shadow_misses", "warn", not misses, {"missed_models": misses}),
                  schema_check(df, SHADOW_SCORES, "shadow_scores")]
        if any(c.severity == "blocking" and not c.passed for c in checks):
            return [], checks
        return [_write_gold(ctx, df, out, "shadow_scores-1", CODE_VERSION)], checks

    return TaskDef(f"score_{slug}", build, asset_outputs=(f"gold.{out}",), max_attempts=6,
                   retry={"initial_interval_seconds": 3600, "backoff_coefficient": 1, "max_interval_seconds": 3600})


def shadow_pipelines(registry: dict[str, Market]) -> list[Pipeline]:
    market = registry.get("entsoe")
    if market is None:
        return []
    fresh = {f"gold.forecasts__{market.id}_{z.lower()}": {"deadline_cron": "0 12 * * *", "tz": market.timezone,
                                                          "expected_partition_offset": 1, "severity": "page"}
             for z in market.zones}
    return [Pipeline("shadow_entsoe_daily", market.timezone, tuple(make_shadow_task(market, z) for z in market.zones),
                     deadline={"relative_to": "partition_start", "offset_minutes": -720, "late_policy": "cancel"},
                     freshness=fresh,
                     description="D8 live shadow forecasts before gate closure (immutable, never backfilled; internal)"),
            Pipeline("shadow_score_entsoe_daily", market.timezone, tuple(make_score_task(market, z) for z in market.zones),
                     description="D8 shadow forecasts settled at actual prices through the Phase C harness (internal)")]
