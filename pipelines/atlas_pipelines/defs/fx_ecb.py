"""`fx_ecb_monthly`: ECB USD-per-EUR reference rates, one month partition (key = YYYY-MM-01) (C5).

Why it exists: USD values of the index. Fetches the month from the ECB Data Portal, keeps the raw
CSV in bronze unchanged, writes silver.fx_rates__ecb_usd_eur (published days only).
Retry rules (outcome classes, CLAUDE.md): network/5xx/429 retried; anything failing a check blocks.
Source approved by the owner 2026-11-27; reuse requires citing the ECB as source.
Who calls it: defs/__init__.py; tests inject `opener` and `now`.
"""

from __future__ import annotations

import calendar
import os
from collections.abc import Callable
from datetime import date, datetime, timezone
from urllib.parse import urlsplit

from atlas_pipelines.core.hashing import sha256_file
from atlas_pipelines.core.http import RateLimiter, http_get
from atlas_pipelines.core.lake import attempt_dir, relative_uri, write_parquet_atomic
from atlas_pipelines.core.limits import load_limit
from atlas_pipelines.core import config
from atlas_pipelines.core.pipeline import Pipeline, TaskDef
from atlas_pipelines.core.task import CheckResult, Materialization, RetryableTaskError, TaskContext
from atlas_pipelines.sources.adapter import write_bronze
from atlas_pipelines.sources.ecb import fx

DATASET = "fx_rates__ecb_usd_eur"


def base_url() -> str:
    """ATLAS_ECB_BASE_URL lets demos use a local fake serving saved real answers; never another host."""
    override = os.environ.get("ATLAS_ECB_BASE_URL")
    if not override:
        return fx.BASE_URL
    host = urlsplit(override).hostname
    if host not in ("127.0.0.1", "localhost"):
        raise RuntimeError(f"ATLAS_ECB_BASE_URL must be a local fake (127.0.0.1/localhost), got host {host!r}")
    return override


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def make_fx_task(*, opener=None, now: Callable[[], datetime] = _utcnow, limiter: RateLimiter | None = None) -> TaskDef:
    def ingest(ctx: TaskContext):
        start = date.fromisoformat(ctx.partition_key)
        if start.day != 1:
            return [], [CheckResult("partition_is_a_month", "blocking", False, {"partition": ctx.partition_key})]
        end = date(start.year, start.month, calendar.monthrange(start.year, start.month)[1])
        lim = limiter or RateLimiter(load_limit("ecb", config.REPO_ROOT / "config" / "limits").rpm)
        res = http_get(base_url(), fx.request_params(start, end), limiter=lim, **({"opener": opener} if opener else {}))
        if res.outcome == "unknown":
            raise RetryableTaskError("network", f"ecb fx {ctx.partition_key}: {res.detail}")
        fetched_at = now()
        b = write_bronze(ctx, source="ecb", dataset="usd_eur", partition_field="month", filename="raw.csv", data=res.body,
                         fetched_at=fetched_at, source_url=res.url_redacted, http_status=res.status, code_version=fx.CODE_VERSION)
        mats, results = [b.materialization], list(b.checks)
        if res.error_class in ("rate_limited", "server_error"):
            raise RetryableTaskError(res.error_class, f"ecb fx {ctx.partition_key}: HTTP {res.status}",
                                     retry_after_s=res.retry_after_s, materializations=mats, checks=results)
        if res.status != 200:
            return mats, results
        df, rows = fx.parse(res.body, fetched_at, b.materialization.uri)
        results += fx.checks(df, rows, start, end)
        if any(c.severity == "blocking" and not c.passed for c in results):
            return mats, results
        out = attempt_dir(ctx.lake_root, "silver", DATASET, "month", ctx.partition_key, ctx.attempt_id) / "part-0.parquet"
        write_parquet_atomic(df, out)
        mats.append(Materialization(f"silver.{DATASET}", ctx.partition_key, relative_uri(ctx.lake_root, out), df.height,
                                    sha256_file(out), "fx_rates-1", fx.CODE_VERSION))
        return mats, results

    return TaskDef("ingest_usd_eur", ingest, asset_outputs=("bronze.ecb_usd_eur", f"silver.{DATASET}"), max_attempts=8,
                   limit_key="ecb", retry={"initial_interval_seconds": 300, "backoff_coefficient": 2, "max_interval_seconds": 3600})


def fx_pipelines(**task_kwargs) -> list[Pipeline]:
    return [Pipeline("fx_ecb_monthly", "Europe/Berlin", (make_fx_task(**task_kwargs),),
                     description="C5 ECB euro reference rates, USD per EUR, one month per partition")]
