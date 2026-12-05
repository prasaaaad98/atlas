"""Atlas wrapper for LT benchmark runs: export a solved PyPSA-Eur network, then validate it (LT-E1).

Why: the solve itself runs in the isolated PyPSA-Eur environment (heavy, owner-launched); Atlas
records what came out of it and checks it against observed prices, with lineage and checks.
Who calls it: defs/__init__.py registration; triggered by hand (`submit`) after a solve ends.

Tasks (one pipeline per run in config/lt/benchmark.yaml; partition = first UTC day):
  export   subprocess to scripts/lt_export_network.py in the PyPSA env; the raw export (CSV+JSON)
           is kept immutable under bronze; silver model prices and silver model system state
           (E3 calibration inputs: residual load, spare capacity, curtailment, storage) are
           written only if the solve is complete (expected hour count, every price finite, no load
           shedding) and the exported state balances (system balance incl. losses, line ratings,
           stored line flows).
  compare  hash-checked model prices + observed silver prices -> gold hourly metrics and daily
           spreads/battery margins (atlas_pipelines.lt.compare). Research diagnostics only.
  evaluate per year and battery: revenue on model prices vs observed prices, reconciled with the
           actual Phase C index (gold.sim_daily, perfect foresight) on the same days ->
           gold.lt_hindcast_eval (the Phase E pass-rule input, ADR-E09).
Invariant: nothing is filled or clipped; a failed check blocks the pointer from moving; hours whose
model input was estimated (config `masked_hours`) are excluded from every metric, with their days.
"""

from __future__ import annotations

import csv
import io
import json
import os
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path

import polars as pl
import yaml

from atlas_pipelines.core.config import REPO_ROOT
from atlas_pipelines.core.hashing import sha256_file
from atlas_pipelines.core.lake import absolute_path, attempt_dir, bronze_dir, relative_uri, write_parquet_atomic
from atlas_pipelines.core.pipeline import Pipeline, TaskDef
from atlas_pipelines.core.task import CheckResult, Materialization
from atlas_pipelines.defs.sim_entsoe import representative_specs
from atlas_pipelines.lt import compare

VERSION = "lt-benchmark-1"
TZ = "Europe/Brussels"     # local day of the ENTSO-E zones being validated (market registry)


# Largest acceptable gap (MW) in the exporter's state checks. Measured on the solved 2023/2024
# networks: 1.4e-5 MW system balance, 3e-6 MW vs stored flows; 1 MW leaves room for float noise only.
STATE_TOL_MW = 1.0


def load_runs(path: Path | None = None) -> dict:
    raw = yaml.safe_load((path or REPO_ROOT / "config/lt/benchmark.yaml").read_text(encoding="utf-8"))
    if raw.get("version") != 1:
        raise ValueError("config/lt/benchmark.yaml: version 1 required")
    for run, cfg in raw["runs"].items():
        try:
            compare_hours(cfg)                  # a bad cut fails at load, not inside a task
        except ValueError as e:
            raise ValueError(f"config/lt/benchmark.yaml run {run}: {e}") from None
    return raw["runs"]


def compare_hours(cfg: dict) -> int:
    """UTC hours from first_utc that are compared with observed prices.

    The full run unless `compare_last_utc` is set (last compared hour's start, inclusive). Why: DE_LU
    day-ahead is 15-minute from 2025-10-01 local (2025-09-30 22:00 UTC); an hourly model is compared on
    the hourly days only (ADR-E10 option a, pre-registered 2026-12-04). The model must still cover its
    full run; only the comparison stops early. A cut off the hour or outside the run is a config error."""
    if not cfg.get("compare_last_utc"):
        return cfg["hours"]
    first = datetime.fromisoformat(cfg["first_utc"].replace("Z", "+00:00"))
    last = datetime.fromisoformat(cfg["compare_last_utc"].replace("Z", "+00:00"))
    n, rem = divmod((last - first).total_seconds(), 3600)
    if rem or not 0 <= n < cfg["hours"]:
        raise ValueError(f"compare_last_utc {cfg['compare_last_utc']} must be on the hour inside the run")
    return int(n) + 1


def pypsa_python() -> Path:
    work = yaml.safe_load((REPO_ROOT / "config/lt/preparation.yaml").read_text(encoding="utf-8"))["work_dir"]
    return REPO_ROOT / work / "pypsa-eur/.pixi/envs/default/python.exe"


def _env(python: Path) -> dict:
    # Same scoping as local_only/lt/runs/run-pypsa.ps1 (conda activation is not run).
    prefix = python.parent
    env = dict(os.environ, PYTHONNOUSERSITE="1", CONDA_PREFIX=str(prefix),
               GDAL_DATA=str(prefix / "Library/share/gdal"), PROJ_DATA=str(prefix / "Library/share/proj"),
               GDAL_DRIVER_PATH=str(prefix / "Library/lib/gdalplugins"))
    env["PATH"] = os.pathsep.join([str(prefix), str(prefix / "Library/bin"), env.get("PATH", "")])
    return env


def slug(run: str) -> str:
    return run.replace("-", "_")


def export_task(run: str, cfg: dict, *, exporter=None) -> TaskDef:
    s = slug(run)
    raw_asset, model_asset = f"bronze.lt_pypsa_export__{s}", f"silver.lt_model_prices__{s}"
    state_asset = f"silver.lt_model_state__{s}"

    def default_exporter(network: Path, out: Path) -> None:
        python = pypsa_python()
        subprocess.run([str(python), "-I", str(REPO_ROOT / "scripts/lt_export_network.py"), str(network), str(out)],
                       check=True, env=_env(python), capture_output=True, timeout=3600)

    def run_fn(ctx):
        network = REPO_ROOT / cfg["network"]
        if not network.is_file():
            return [], [CheckResult("network_present", "blocking", False, {"network": cfg["network"]})]
        # Raw export is bronze: immutable, keyed by creation time, never overwritten.
        out = bronze_dir(ctx.lake_root, "lt_pypsa", f"export__{s}", "date", ctx.partition_key, datetime.now(timezone.utc))
        (exporter or default_exporter)(network, out)
        prices_path, summary_path = out / "prices.csv", out / "summary.json"
        summary = json.loads(summary_path.read_text(encoding="utf-8"))
        mats = [Materialization(raw_asset, ctx.partition_key, relative_uri(ctx.lake_root, summary_path), 1,
                                sha256_file(summary_path), summary.get("export_version", "lt-export-1"), VERSION)]
        first = datetime.fromisoformat(cfg["first_utc"].replace("Z", "+00:00"))
        checks = [
            CheckResult("snapshot_count", "blocking", summary["snapshots"] == cfg["hours"],
                        {"snapshots": summary["snapshots"], "expected": cfg["hours"]}),
            CheckResult("first_snapshot", "blocking",
                        datetime.fromisoformat(summary["first_snapshot"]).replace(tzinfo=timezone.utc) == first,
                        {"first": summary["first_snapshot"]}),
            CheckResult("prices_finite", "blocking", summary["non_finite_prices"] == 0,
                        {"non_finite": summary["non_finite_prices"], "cells": summary["price_cells"]}),
            CheckResult("no_load_shedding", "blocking", summary["load_shed_mwh"] == 0,
                        {"load_shed_mwh": summary["load_shed_mwh"]}),
            CheckResult("network_hash_recorded", "warn", bool(summary.get("sha256")), {"sha256": summary.get("sha256")}),
        ]
        # E3 system state (lt-export-2). The exporter derives AC imports (stored line flows are
        # incomplete after a rolling-horizon solve); these checks are what make the derived values
        # trustworthy: system balance incl. losses, line ratings, agreement with stored flows.
        state_path = out / "state.csv"
        sc = summary.get("state_checks") or {}
        checks.append(CheckResult("state_exported", "blocking", state_path.is_file() and bool(sc),
                                  {"state_csv": state_path.is_file(), "export_version": summary.get("export_version")}))
        if state_path.is_file() and sc:
            stored_gap = sc.get("implied_vs_stored_line_flow_gap_mw")
            checks.append(CheckResult(
                "state_balance_closes", "blocking",
                sc["system_ac_import_gap_mw"] <= STATE_TOL_MW and sc["ac_import_over_line_rating_mw"] <= STATE_TOL_MW
                and (stored_gap is None or stored_gap <= STATE_TOL_MW), {**sc, "tolerance_mw": STATE_TOL_MW}))
        if not all(c.passed for c in checks if c.severity == "blocking"):
            return mats, checks
        rows = list(csv.DictReader(io.StringIO(prices_path.read_text(encoding="utf-8"))))
        df = compare.parse_export(rows).with_columns(pl.lit(run).alias("run"), pl.lit(summary["sha256"]).alias("network_sha256"))
        target = attempt_dir(ctx.lake_root, "silver", f"lt_model_prices__{s}", "date", ctx.partition_key, ctx.attempt_id) / "part-0.parquet"
        write_parquet_atomic(df, target)
        mats.append(Materialization(model_asset, ctx.partition_key, relative_uri(ctx.lake_root, target), df.height,
                                    sha256_file(target), "lt-model-prices-1", VERSION))
        state = compare.parse_state(list(csv.DictReader(io.StringIO(state_path.read_text(encoding="utf-8")))))
        state = state.with_columns(pl.lit(run).alias("run"), pl.lit(summary["sha256"]).alias("network_sha256"))
        target = attempt_dir(ctx.lake_root, "silver", f"lt_model_state__{s}", "date", ctx.partition_key, ctx.attempt_id) / "part-0.parquet"
        write_parquet_atomic(state, target)
        mats.append(Materialization(state_asset, ctx.partition_key, relative_uri(ctx.lake_root, target), state.height,
                                    sha256_file(target), "lt-model-state-1", VERSION))
        return mats, checks

    return TaskDef("export", run_fn, asset_outputs=(raw_asset, model_asset, state_asset))


def compare_task(run: str, cfg: dict) -> TaskDef:
    s = slug(run)
    outputs = (f"gold.lt_validation_hourly__{s}", f"gold.lt_validation_daily__{s}")

    def read(ctx, asset: str, key: str) -> tuple[pl.DataFrame, str]:
        p = ctx.resolve_input(asset, key)
        if not p:
            raise ValueError(f"missing {asset} {key}")
        path = absolute_path(ctx.lake_root, p["uri"])
        if sha256_file(path) != p["content_hash"]:
            raise ValueError(f"hash mismatch {asset} {key}")
        return pl.read_parquet(path), p["content_hash"]

    def run_fn(ctx):
        first = datetime.fromisoformat(cfg["first_utc"].replace("Z", "+00:00"))
        hours = compare_hours(cfg)
        last = first + timedelta(hours=hours - 1)
        try:
            model, model_hash = read(ctx, f"silver.lt_model_prices__{s}", ctx.partition_key)
            hourly, daily, checks, ids = [], [], [], [model_hash]
            masked = set()
            if cfg.get("masked_hours"):
                # Estimated model inputs (owner exception, ADR-E07): excluded from every metric.
                mask_path = REPO_ROOT / cfg["masked_hours"]
                masked = compare.load_mask(json.loads(mask_path.read_text(encoding="utf-8")))
                checks.append(CheckResult("masked_hours_loaded", "warn", True,
                                          {"file": cfg["masked_hours"], "sha256": sha256_file(mask_path),
                                           "hours": sorted(t.isoformat() for t in masked)}))
            for zone, z in cfg["zones"].items():
                frames, day = [], (first - timedelta(days=1)).date()
                while day <= (last + timedelta(days=1)).date():
                    df, h = read(ctx, f"silver.power_prices__entsoe_{zone.lower()}", day.isoformat())
                    frames.append(df)
                    ids.append(h)
                    day += timedelta(days=1)
                joined, cks = compare.join_zone(model, pl.concat(frames), zone, z["bus"], first, hours)
                checks += cks
                if joined.is_empty():
                    continue
                joined, n_masked = compare.apply_mask(joined, masked)
                hourly.append({"zone": zone, "bus": z["bus"], "masked_hours": n_masked, **compare.hourly_metrics(joined)})
                d, dck = compare.daily_rows(joined, compare.complete_days(joined, TZ), representative_specs(), ids[:1])
                checks += dck
                daily.append(d)
        except (ValueError, OSError) as error:
            return [], [CheckResult("inputs_valid", "blocking", False, {"error": str(error)})]
        if not all(c.passed for c in checks if c.severity == "blocking"):
            return [], checks
        mats = []
        for asset, frame in zip(outputs, (pl.DataFrame(hourly), pl.concat(daily))):
            frame = frame.with_columns(pl.lit(run).alias("run"), pl.lit(VERSION).alias("method_version"))
            target = attempt_dir(ctx.lake_root, "gold", asset.split(".", 1)[1], "date", ctx.partition_key, ctx.attempt_id) / "part-0.parquet"
            write_parquet_atomic(frame, target)
            mats.append(Materialization(asset, ctx.partition_key, relative_uri(ctx.lake_root, target), frame.height,
                                        sha256_file(target), "lt-validation-1", VERSION))
        return mats, checks

    return TaskDef("compare", run_fn, deps=("export",), asset_outputs=outputs)


def evaluate_task(run: str, cfg: dict) -> TaskDef:
    """E2 battery revenue: validation margins per year vs the actual Phase C index (ADR-E09)."""
    s = slug(run)
    output = f"gold.lt_hindcast_eval__{s}"

    def read(ctx, asset: str, key: str) -> tuple[pl.DataFrame, str]:
        p = ctx.resolve_input(asset, key)
        if not p:
            raise ValueError(f"missing {asset} {key}")
        path = absolute_path(ctx.lake_root, p["uri"])
        if sha256_file(path) != p["content_hash"]:
            raise ValueError(f"hash mismatch {asset} {key}")
        return pl.read_parquet(path), p["content_hash"]

    def run_fn(ctx):
        year = datetime.fromisoformat(cfg["first_utc"].replace("Z", "+00:00")).year
        try:
            daily, _ = read(ctx, f"gold.lt_validation_daily__{s}", ctx.partition_key)
            frames, checks = [], []
            for zone in cfg["zones"]:
                # The index for the whole calendar year; a missing index day is an error, never skipped.
                index, day = [], datetime(year, 1, 1).date()
                while day.year == year:
                    df, _ = read(ctx, f"gold.sim_daily__entsoe_{zone.lower()}", day.isoformat())
                    index.append(df)
                    day += timedelta(days=1)
                rows, cks = compare.hindcast_eval(daily, pl.concat(index, how="diagonal_relaxed"), zone, year)
                checks += [CheckResult(c.check_name, c.severity, c.passed, {"zone": zone, **c.metrics}) for c in cks]
                frames.append(rows)
        except (ValueError, OSError) as error:
            return [], [CheckResult("inputs_valid", "blocking", False, {"error": str(error)})]
        if not all(c.passed for c in checks if c.severity == "blocking"):
            return [], checks
        frame = pl.concat(frames).with_columns(pl.lit(run).alias("run"), pl.lit(compare.EVAL_VERSION).alias("method_version"))
        target = attempt_dir(ctx.lake_root, "gold", output.split(".", 1)[1], "date", ctx.partition_key, ctx.attempt_id) / "part-0.parquet"
        write_parquet_atomic(frame, target)
        return [Materialization(output, ctx.partition_key, relative_uri(ctx.lake_root, target), frame.height,
                                sha256_file(target), "lt-hindcast-eval-1", VERSION)], checks

    return TaskDef("evaluate", run_fn, deps=("compare",), asset_outputs=(output,))


def lt_benchmark_pipelines() -> list[Pipeline]:
    return [Pipeline(f"lt_benchmark_{slug(run)}", "UTC",
                     (export_task(run, cfg), compare_task(run, cfg), evaluate_task(run, cfg)),
                     description="LT benchmark: export a solved PyPSA-Eur network and validate it against observed prices")
            for run, cfg in load_runs().items()]
