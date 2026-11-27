"""`report_entsoe_monthly`: the monthly cross-market internal report as an Atlas asset (C8).

Why it exists: PHASE_C_PLAN.md C8. One task per month (partition YYYY-MM-01) reads, for every
ENTSO-E launch zone, gold.index_monthly (the month and the 11 before it), gold.spread_index and
silver.power_prices (the month's days), and writes gold.report_cross_market__entsoe as one
markdown file (report.md; the lake catalog lists only parquet, so it is not a DuckDB view).
`python -m atlas_pipelines internal-report --month YYYY-MM` copies the current, hash-checked file
to reports/internal/<yyyy-mm>-cross-market.md.
Inputs are read only if their bytes match their pointer's hash. A zone without this month's index
is waited for (the index is rebuilt after the month ends) until REPORT_WAIT_DAYS after the month,
then blocks; an incomplete index month is reported, marked "no" under complete, and warned.
Who calls it: defs/__init__.py; the monthly schedule (config/schedules/sim.yaml) and backfills.
The output is always internal (sim/report.INTERNAL on every page).
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import date, datetime, timedelta, timezone

import polars as pl

from atlas_pipelines.core.hashing import sha256_file
from atlas_pipelines.core.lake import absolute_path, attempt_dir, relative_uri, write_bytes_atomic
from atlas_pipelines.core.markets import Market
from atlas_pipelines.core.pipeline import Pipeline, TaskDef
from atlas_pipelines.core.task import CheckResult, Materialization, RetryableTaskError, TaskContext
from atlas_pipelines.sim import index, report

CODE_VERSION = "sim_report-1"
DATASET = "report_cross_market__entsoe"
REPORT_WAIT_DAYS = 10
TRAIL_MONTHS = 12


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _months_back(month: date, n: int) -> list[date]:
    out, m = [], month
    for _ in range(n):
        out.append(m)
        m = (m - timedelta(days=1)).replace(day=1)
    return sorted(out)


def make_report_task(market: Market, *, now: Callable[[], datetime] = _utcnow) -> TaskDef:
    zones = list(market.zones)

    def build(ctx: TaskContext):
        month = date.fromisoformat(ctx.partition_key)
        if month.day != 1:
            return [], [CheckResult("partition_is_a_month", "blocking", False, {"partition": ctx.partition_key})]
        days = index.month_days(month)
        trace, tampered = [], []

        def read(asset: str, key: str) -> pl.DataFrame | None:
            cur = ctx.resolve_input(asset, key)
            if cur is None:
                return None
            digest = sha256_file(absolute_path(ctx.lake_root, cur["uri"]))
            if digest != cur["content_hash"]:
                tampered.append({"asset": asset, "partition": key})
                return None
            trace.append({"asset": asset, "partition": key, "hash": digest})
            return pl.read_parquet(absolute_path(ctx.lake_root, cur["uri"]))

        def concat(frames):
            frames = [f for f in frames if f is not None]
            return pl.concat(frames, how="diagonal_relaxed") if frames else pl.DataFrame()

        inputs, missing = {}, []
        for z in zones:
            slug = z.lower()
            idx_asset = f"gold.index_monthly__{market.id}_{slug}"
            trail = concat(read(idx_asset, m.isoformat()) for m in _months_back(month, TRAIL_MONTHS))
            this = trail.filter(pl.col("month") == month) if trail.height else trail
            if not this.height:
                missing.append(idx_asset)
            inputs[z] = {"index": this if this.height else pl.DataFrame(schema={"spec_id": pl.String,
                                                                                    "methodology_version": pl.String}),
                         "trail": trail if trail.height else pl.DataFrame(schema={"month": pl.Date}),
                         "spreads": concat(read(f"gold.spread_index__{market.id}_{slug}", d.isoformat()) for d in days),
                         "prices": concat(read(f"silver.power_prices__{market.id}_{slug}", d.isoformat()) for d in days)}
        if tampered:
            return [], [CheckResult("input_hash_matches_pointer", "blocking", False, {"inputs": tampered[:20]})]
        if missing:
            wait_until = market.day_bounds_utc(days[-1])[1] + timedelta(days=REPORT_WAIT_DAYS)
            if now() < wait_until:
                raise RetryableTaskError("source_not_ready", f"report {month:%Y-%m}: waiting for {missing}",
                                         retry_after_s=3600)
            return [], [CheckResult("index_present", "blocking", False, {"missing": missing})]
        incomplete = sorted({z for z in zones if not inputs[z]["index"]["complete"].all()})
        versions = sorted({v for z in zones for v in inputs[z]["index"]["methodology_version"].to_list()})
        checks = [CheckResult("index_present", "blocking", True, {"zones": zones}),
                  CheckResult("index_months_complete", "warn", not incomplete, {"incomplete": incomplete}),
                  CheckResult("single_methodology_version", "warn", len(versions) == 1, {"versions": versions})]
        text = report.build(month, zones, inputs, market, trace)
        path = attempt_dir(ctx.lake_root, "gold", DATASET, "date", ctx.partition_key, ctx.attempt_id) / "report.md"
        write_bytes_atomic(path, text.encode("utf-8"))
        return [Materialization(f"gold.{DATASET}", ctx.partition_key, relative_uri(ctx.lake_root, path), len(zones),
                                sha256_file(path), report.REPORT_VERSION, CODE_VERSION)], checks

    return TaskDef("report_cross_market", build, asset_outputs=(f"gold.{DATASET}",), max_attempts=12,
                   retry={"initial_interval_seconds": 3600, "backoff_coefficient": 1, "max_interval_seconds": 3600})


def report_pipelines(registry: dict[str, Market], **task_kwargs) -> list[Pipeline]:
    market = registry.get("entsoe")
    if market is None or "simulation" not in ((market.raw or {}).get("entsoe") or {}):
        return []
    return [Pipeline("report_entsoe_monthly", market.timezone, (make_report_task(market, **task_kwargs),),
                     description="C8 monthly cross-market internal report from gold tables (internal: not for distribution)")]
