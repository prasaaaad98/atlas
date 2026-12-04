"""LT price-shape calibration (E3): fit candidate corrections of model prices on hindcast years.

Why it exists: a cost-based system model gets the price LEVEL roughly right but its daily shape is far
too flat for batteries (2023 DE_LU: model-price battery revenue -89% vs the index; TB2 ratio 0.20).
Phase E's pass rule (ADR-E09) is on battery revenue, so a versioned statistical correction is applied
to model prices before the Phase C simulator runs on them (PHASE_E_PLAN.md section 4, ADR-E04).
Who calls it: scripts/lt_calibrate.py (fit/score) and unit tests. Pure functions over polars frames
and plain dicts; no lake, Atlas or PyPSA imports.

Invariants:
- A calibration is learned only from its fit years (recorded in the artefact); score() refuses to
  call a fit year "out of sample" (in_sample must be stated, and is reported as such).
- Fits refuse thin or non-finite data: every season needs min_fit_hours_per_season finite pairs.
- apply() never fills: a non-finite model price or an hour whose season was not fitted is an error;
  daily_shape_mapping also needs complete UTC days.
- Artefacts carry the calibration version, method, settings and a hash of the training pairs, so a
  calibrated series can always be traced to exactly what it was learned from.
"""
from __future__ import annotations

import hashlib
import json
from datetime import date, datetime

import numpy as np
import polars as pl

from atlas_pipelines.core.task import CheckResult

CODE_VERSION = "lt-calibrate-1"
METHODS = ("identity", "variance_scaling", "quantile_mapping", "daily_shape_mapping")


def season_of(months: dict[str, list[int]]) -> dict[int, str]:
    """month -> season name; every month exactly once (config error otherwise)."""
    out: dict[int, str] = {}
    for name, ms in months.items():
        for m in ms:
            if m in out:
                raise ValueError(f"month {m} is in seasons {out[m]!r} and {name!r}")
            out[m] = name
    if sorted(out) != list(range(1, 13)):
        raise ValueError(f"seasons must cover months 1..12 once, got {sorted(out)}")
    return out


def _with_season(df: pl.DataFrame, months: dict[int, str]) -> pl.DataFrame:
    return df.with_columns(pl.col("interval_start_utc").dt.month()
                           .replace_strict(months, return_dtype=pl.String).alias("season"))


def pairs_hash(pairs: pl.DataFrame) -> str:
    """SHA-256 over (UTC hour, model, observed) rows in time order: what the fit saw."""
    p = pairs.sort("interval_start_utc")
    h = hashlib.sha256()
    for t, m, o in zip(p["interval_start_utc"].to_list(), p["model"].to_list(), p["observed"].to_list()):
        h.update(f"{t.isoformat()},{m!r},{o!r}\n".encode())
    return h.hexdigest()


def _tie_mean_curve(mq: np.ndarray, oq: np.ndarray) -> tuple[list[float], list[float]]:
    """Merit-order prices repeat (many hours at one marginal cost), so several quantile knots can share
    a model value. A shared value maps to the MEAN of their observed quantiles (its conditional
    expectation under the fitted distributions) instead of an arbitrary end of the tie."""
    xs, ys = [], []
    for x in np.unique(mq):
        xs.append(float(x))
        ys.append(float(oq[mq == x].mean()))
    return xs, ys


def _qm_curve(m: np.ndarray, o: np.ndarray, knots: int) -> dict:
    q = np.linspace(0.0, 1.0, knots)
    xs, ys = _tie_mean_curve(np.quantile(m, q), np.quantile(o, q))
    return {"model_knots": xs, "observed_knots": ys}


def _qm_apply(x: np.ndarray, p: dict) -> np.ndarray:
    kx, ky = np.asarray(p["model_knots"]), np.asarray(p["observed_knots"])
    y = np.interp(x, kx, ky)
    # Outside the fitted range keep the end offset (no extrapolated slope).
    y = np.where(x < kx[0], x + (ky[0] - kx[0]), y)
    return np.where(x > kx[-1], x + (ky[-1] - kx[-1]), y)


def _daily_parts(df: pl.DataFrame, cols: list[str]) -> pl.DataFrame:
    """UTC-day mean and within-day deviation per column (`<c>_day`, `<c>_dev`), plus hours per day.
    UTC days keep this market-generic; a day straddles local midnight by the zone's UTC offset."""
    day = pl.col("interval_start_utc").dt.date()
    return df.with_columns(pl.len().over(day).alias("day_hours"),
                           *[pl.col(c).mean().over(day).alias(f"{c}_day") for c in cols])              .with_columns(*[(pl.col(c) - pl.col(f"{c}_day")).alias(f"{c}_dev") for c in cols])


def fit(method: str, pairs: pl.DataFrame, cfg: dict, zone: str, fit_years: list[int]) -> dict:
    """pairs: (interval_start_utc UTC, model, observed) hourly rows of the fit years for one zone.
    Returns a JSON-serialisable artefact. Raises ValueError on any refused fit."""
    if method not in METHODS:
        raise ValueError(f"unknown calibration method {method!r}; known: {METHODS}")
    if method not in cfg["candidates"]:
        raise ValueError(f"method {method!r} is not a configured candidate")
    years = sorted(set(pairs["interval_start_utc"].dt.year().to_list()))
    if years != sorted(fit_years):
        raise ValueError(f"training pairs cover years {years}, expected fit years {sorted(fit_years)}")
    bad = pairs.filter(~pl.col("model").is_finite() | ~pl.col("observed").is_finite()
                       | pl.col("model").is_null() | pl.col("observed").is_null())
    if bad.height:
        raise ValueError(f"{bad.height} training hours have a missing or non-finite price (never filled)")
    if pairs["interval_start_utc"].is_duplicated().any():
        raise ValueError("training pairs have duplicate hours")
    months = season_of(cfg["seasons"])
    df = _with_season(pairs, months)
    if method == "daily_shape_mapping":
        # Only complete UTC days: a partial day's mean (e.g. masked hours) is not that day's level.
        df = _daily_parts(df, ["model", "observed"]).filter(pl.col("day_hours") == 24)
    params: dict[str, dict] = {}
    for name in cfg["seasons"]:
        s = df.filter(pl.col("season") == name)
        if s.height < cfg["min_fit_hours_per_season"]:
            raise ValueError(f"season {name}: {s.height} fit hours < {cfg['min_fit_hours_per_season']}")
        m, o = s["model"].to_numpy(), s["observed"].to_numpy()
        if method == "identity":
            params[name] = {}
        elif method == "variance_scaling":
            sd_m = float(m.std())
            if sd_m == 0:
                raise ValueError(f"season {name}: model prices are constant; spread cannot be scaled")
            params[name] = {"mean_model": float(m.mean()), "mean_observed": float(o.mean()),
                            "scale": float(o.std()) / sd_m}
        elif method == "quantile_mapping":
            params[name] = _qm_curve(m, o, int(cfg["candidates"][method]["knots"]))
        else:
            k = int(cfg["candidates"][method]["knots"])
            days = s.unique(pl.col("interval_start_utc").dt.date(), keep="first")
            params[name] = {"level": _qm_curve(days["model_day"].to_numpy(), days["observed_day"].to_numpy(), k),
                            "shape": _qm_curve(s["model_dev"].to_numpy(), s["observed_dev"].to_numpy(), k),
                            "days": days.height}
        params[name]["hours"] = s.height
    return {"calibration_version": cfg["calibration_version"], "code_version": CODE_VERSION, "method": method,
            "zone": zone, "fit_years": sorted(fit_years), "seasons": cfg["seasons"],
            "settings": cfg["candidates"].get(method) or {}, "training_hours": pairs.height,
            "training_pairs_sha256": pairs_hash(pairs), "params": params}


def apply(artefact: dict, model: pl.DataFrame) -> pl.DataFrame:
    """model: (interval_start_utc, model) -> same rows plus `calibrated`. Never fills."""
    if artefact.get("code_version") != CODE_VERSION:
        raise ValueError(f"artefact code_version {artefact.get('code_version')!r} != {CODE_VERSION!r}")
    if model["model"].is_null().any() or not bool(model["model"].is_finite().all()):
        raise ValueError("model prices contain a missing or non-finite value (never filled)")
    months = season_of(artefact["seasons"])
    df = _with_season(model, months)
    out = np.empty(df.height)
    seasons = df["season"].to_numpy()
    x = df["model"].to_numpy()
    unfitted = set(seasons.tolist()) - set(artefact["params"])
    if unfitted:
        raise ValueError(f"no fitted parameters for seasons {sorted(unfitted)}")
    if artefact["method"] == "daily_shape_mapping":
        parts = _daily_parts(df, ["model"])
        short = parts.filter(pl.col("day_hours") != 24)
        if short.height:
            raise ValueError(f"daily_shape_mapping needs complete UTC days; {short['interval_start_utc'].dt.date().n_unique()} "
                             "day(s) incomplete (never filled)")
        level, dev = parts["model_day"].to_numpy(), parts["model_dev"].to_numpy()
    for name, p in artefact["params"].items():
        sel = seasons == name
        if not sel.any():
            continue
        xs = x[sel]
        if artefact["method"] == "identity":
            out[sel] = xs
        elif artefact["method"] == "variance_scaling":
            out[sel] = p["mean_observed"] + p["scale"] * (xs - p["mean_model"])
        elif artefact["method"] == "quantile_mapping":
            out[sel] = _qm_apply(xs, p)
        else:
            out[sel] = _qm_apply(level[sel], p["level"]) + _qm_apply(dev[sel], p["shape"])
    return df.drop("season").with_columns(pl.Series("calibrated", out))


def score_label(artefact: dict, year: int, in_sample: bool) -> str:
    """'in_sample' or 'out_of_sample'. Refuses to call a fit year out of sample (leakage)."""
    fitted = year in artefact["fit_years"]
    if fitted and not in_sample:
        raise ValueError(f"{year} is a fit year of this calibration; it can only be scored in_sample")
    if not fitted and in_sample:
        raise ValueError(f"{year} is not a fit year; in_sample would mislabel an out-of-sample score")
    return "in_sample" if fitted else "out_of_sample"


def score_window(cfg: dict, year: int) -> tuple[date, date] | None:
    """Pre-registered evaluation window (local dates, inclusive) for `year`, or None for the full year.
    ADR-E10 option (a), owner 2026-12-04: 2025 is judged on 2025-01-01..09-30 because DE_LU day-ahead
    is 15-minute from 2025-10-01 and an hourly model cannot carry intra-hour spreads. Fixed in config
    before the test year is looked at; a window outside its own year is a config error."""
    w = (cfg.get("score_windows") or {}).get(year)
    if w is None:
        return None
    first = date.fromisoformat(str(w["first_local_date"]))
    last = date.fromisoformat(str(w["last_local_date"]))
    if not (first.year == last.year == year and first <= last):
        raise ValueError(f"score window {first}..{last} must be ordered and inside {year}")
    return first, last


def previous_period(first: date, last: date) -> tuple[date, date]:
    """Same calendar period one year earlier: the naive "last year's revenue" forecast on the same
    days as the window. A window starting or ending on 29 February has no twin (refused)."""
    try:
        return first.replace(year=first.year - 1), last.replace(year=last.year - 1)
    except ValueError:
        raise ValueError(f"window {first}..{last} has no previous-year day for 29 February") from None


def distribution_checks(cal: pl.DataFrame, observed: pl.DataFrame) -> dict:
    """Diagnostics on the shape the battery cares about (not gated): level, spread, negatives."""
    c, o = cal["calibrated"], observed["observed"]
    return {"hours": cal.height, "mean_calibrated": float(c.mean()), "mean_observed": float(o.mean()),
            "std_calibrated": float(c.std()), "std_observed": float(o.std()),
            "negative_hours_calibrated": int((c < 0).sum()), "negative_hours_observed": int((o < 0).sum())}


def pass_rule(model_revenue: float, index_same_days: float, naive_revenue: float, index_naive_days: float,
              tolerance: float = 0.15) -> tuple[dict, CheckResult]:
    """ADR-E09 two-part rule for one duration: |model/index - 1| <= tolerance AND smaller than the naive
    forecast's |naive/index - 1| (each against the index on the days it covers)."""
    if index_same_days <= 0 or index_naive_days <= 0:
        raise ValueError("index revenue must be positive to define a relative error")
    err = model_revenue / index_same_days - 1
    naive = naive_revenue / index_naive_days - 1
    m = {"error": err, "naive_error": naive, "tolerance": tolerance,
         "within_tolerance": abs(err) <= tolerance, "beats_naive": abs(err) < abs(naive)}
    return m, CheckResult("pass_rule_adr_e09", "warn", m["within_tolerance"] and m["beats_naive"], m)


def dumps(artefact: dict) -> str:
    """Canonical JSON (sorted keys) so the artefact file hash is stable."""
    return json.dumps(artefact, indent=2, sort_keys=True, default=lambda v: v.isoformat()
                      if isinstance(v, datetime) else str(v)) + "\n"
