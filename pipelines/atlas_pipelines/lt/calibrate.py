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

CODE_VERSION = "lt-calibrate-3"
# lt-calibrate-2 added the system-state methods, lt-calibrate-3 the two level variants of
# daily_shape_state_adder; earlier methods are unchanged, so lt-cal-1/2 artefacts stay applicable.
COMPATIBLE_CODE_VERSIONS = ("lt-calibrate-1", "lt-calibrate-2", CODE_VERSION)
# lt-calibrate-3 (ADR-E12): the lt-cal-2 daily-level quantile map is anchored on the fit year's price
# range, so a cheaper year lands in its tail (2024: level -20% while the raw model was +5%). These keep
# daily_shape_state_adder's within-day shape and adder but take the daily level from the raw model
# (raw_level) or from one straight line per season (linear_level), neither bounded by the fit range.
LEVEL_METHODS = ("state_adder_raw_level", "state_adder_linear_level")
METHODS = ("identity", "variance_scaling", "quantile_mapping", "daily_shape_mapping",
           "regression_system_state", "daily_shape_state", "scarcity_adder", "daily_shape_state_adder",
           *LEVEL_METHODS)
# Methods that need the model's system state at the zone bus (silver.lt_model_state, lt-export-2).
STATE_METHODS = ("regression_system_state", "daily_shape_state", "scarcity_adder", "daily_shape_state_adder",
                 *LEVEL_METHODS)
DAILY_METHODS = ("daily_shape_mapping", "daily_shape_state", "scarcity_adder", "daily_shape_state_adder",
                 *LEVEL_METHODS)
STATE_SHAPE_METHODS = ("daily_shape_state", "daily_shape_state_adder", *LEVEL_METHODS)   # within-day state deviations
STATE_INPUTS = ("load_mw", "residual_load_mw", "spare_capacity_mw", "vre_curtailment_mw", "storage_soc_frac")
FEATURES = ("rl_gw", "spare_frac", "curt_gw", "soc_frac")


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


def pairs_hash(pairs: pl.DataFrame, extra: tuple[str, ...] = ()) -> str:
    """SHA-256 over (UTC hour, model, observed[, extra columns]) rows in time order: what the fit saw.
    Without extra columns the hash is the lt-calibrate-1 hash (unchanged)."""
    p = pairs.sort("interval_start_utc")
    h = hashlib.sha256()
    cols = [p[c].to_list() for c in extra]
    for i, (t, m, o) in enumerate(zip(p["interval_start_utc"].to_list(), p["model"].to_list(), p["observed"].to_list())):
        tail = "".join(f",{c[i]!r}" for c in cols)
        h.update(f"{t.isoformat()},{m!r},{o!r}{tail}\n".encode())
    return h.hexdigest()


def state_features(df: pl.DataFrame) -> pl.DataFrame:
    """Add the calibration features from the zone bus's model state (silver.lt_model_state):
    rl_gw residual load (GW), spare_frac spare conventional capacity / load (scarcity margin),
    curt_gw renewable curtailment (GW, the model's surplus), soc_frac storage fill (0..1).
    Refuses missing, non-finite or impossible inputs (never filled)."""
    missing = [c for c in STATE_INPUTS if c not in df.columns]
    if missing:
        raise ValueError(f"system-state methods need columns {missing} (lt-export-2 model state)")
    bad = df.filter(pl.any_horizontal(*[pl.col(c).is_null() | ~pl.col(c).is_finite() for c in STATE_INPUTS])
                    | (pl.col("load_mw") <= 0))
    if bad.height:
        raise ValueError(f"{bad.height} hours have a missing, non-finite or non-positive-load state (never filled)")
    return df.with_columns((pl.col("residual_load_mw") / 1000).alias("rl_gw"),
                           (pl.col("spare_capacity_mw") / pl.col("load_mw")).alias("spare_frac"),
                           (pl.col("vre_curtailment_mw") / 1000).alias("curt_gw"),
                           pl.col("storage_soc_frac").alias("soc_frac"))


def _ols(x: np.ndarray, y: np.ndarray, what: str) -> list[float]:
    """Least squares; a rank-deficient design (e.g. a feature constant in a season) is refused."""
    beta, _, rank, _ = np.linalg.lstsq(x, y, rcond=None)
    if rank < x.shape[1]:
        raise ValueError(f"{what}: design matrix rank {rank} < {x.shape[1]} (a feature is constant or collinear)")
    return [float(b) for b in beta]


def _regression_design(df: pl.DataFrame) -> np.ndarray:
    """Hourly regression terms: intercept, model price, residual load (and its square: price rises
    faster as residual load approaches capacity), spare margin, curtailment, storage fill."""
    rl = df["rl_gw"].to_numpy()
    return np.column_stack([np.ones(df.height), df["model"].to_numpy(), rl, rl * rl, df["spare_frac"].to_numpy(),
                            df["curt_gw"].to_numpy(), df["soc_frac"].to_numpy()])


# Within-day terms of daily_shape_state: deviations from the UTC-day mean (no intercept: they sum
# to zero over a day). Storage fill is left out: within a day it follows the model's own dispatch.
DEV_FEATURES = ("model", "rl_gw", "spare_frac", "curt_gw")


def _dev_design(df: pl.DataFrame) -> np.ndarray:
    return np.column_stack([df[f"{c}_dev"].to_numpy() for c in DEV_FEATURES])


def _bin_edges(x: np.ndarray, bins: int) -> list[float]:
    return [float(v) for v in np.unique(np.quantile(x, np.linspace(0, 1, bins + 1)[1:-1]))]


def _adder_fit(s: pl.DataFrame, resid: np.ndarray, settings: dict) -> dict:
    """Mean residual per state bin: surplus hours (curtailment > threshold) by curtailment bins,
    other hours by spare-margin bins. A group too thin for its bins gets one bin; a group thinner
    than min_bin_hours gets no adder (0, recorded with its hour count)."""
    curt, spare = s["curt_gw"].to_numpy(), s["spare_frac"].to_numpy()
    surplus = curt > float(settings["surplus_threshold_gw"])
    out: dict = {"surplus_threshold_gw": float(settings["surplus_threshold_gw"])}
    n_min = int(settings["min_bin_hours"])
    for name, sel, x, bins in (("surplus", surplus, curt, int(settings["surplus_bins"])),
                               ("margin", ~surplus, spare, int(settings["margin_bins"]))):
        if sel.sum() < n_min:
            out[name] = {"edges": [], "adders": [], "hours": int(sel.sum()), "note": "too few hours; no adder"}
            continue
        if sel.sum() < n_min * bins:
            bins = 1
        edges = _bin_edges(x[sel], bins)
        idx = np.searchsorted(edges, x[sel], side="right")
        adders = [float(resid[sel][idx == b].mean()) if (idx == b).any() else 0.0 for b in range(len(edges) + 1)]
        out[name] = {"edges": edges, "adders": adders, "hours": int(sel.sum())}
    return out


def _adder_apply(curt: np.ndarray, spare: np.ndarray, p: dict) -> np.ndarray:
    out = np.zeros(curt.size)
    surplus = curt > p["surplus_threshold_gw"]
    for name, sel, x in (("surplus", surplus, curt), ("margin", ~surplus, spare)):
        g = p[name]
        if g["adders"] and sel.any():
            out[sel] = np.asarray(g["adders"])[np.searchsorted(g["edges"], x[sel], side="right")]
    return out


def _dsm_params(s: pl.DataFrame, k: int) -> dict:
    """daily_shape_mapping parameters from complete-day rows with model/observed day and dev columns."""
    days = s.unique(pl.col("interval_start_utc").dt.date(), keep="first")
    return {"level": _qm_curve(days["model_day"].to_numpy(), days["observed_day"].to_numpy(), k),
            "shape": _qm_curve(s["model_dev"].to_numpy(), s["observed_dev"].to_numpy(), k),
            "days": days.height}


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


def _level_fit(method: str, days: pl.DataFrame, what: str) -> dict:
    """Daily level of a LEVEL_METHODS candidate from complete fit days (model_day, observed_day)."""
    if method == "state_adder_raw_level":
        return {"kind": "raw"}
    x = np.column_stack([np.ones(days.height), days["model_day"].to_numpy()])
    a, b = _ols(x, days["observed_day"].to_numpy(), what)
    return {"kind": "linear", "intercept": a, "slope": b}


def _level_apply(level: np.ndarray, p: dict) -> np.ndarray:
    return level.copy() if p["kind"] == "raw" else p["intercept"] + p["slope"] * level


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
    settings = cfg["candidates"].get(method) or {}
    if method in STATE_METHODS:
        df = state_features(df)
    if method in DAILY_METHODS:
        # Only complete UTC days: a partial day's mean (e.g. masked hours) is not that day's level.
        cols = ["model", "observed"] + (list(DEV_FEATURES[1:]) if method in STATE_SHAPE_METHODS else [])
        df = _daily_parts(df, cols).filter(pl.col("day_hours") == 24)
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
            params[name] = _qm_curve(m, o, int(settings["knots"]))
        elif method == "daily_shape_mapping":
            params[name] = _dsm_params(s, int(settings["knots"]))
        elif method == "regression_system_state":
            params[name] = {"terms": ["intercept", "model", "rl_gw", "rl_gw^2", "spare_frac", "curt_gw", "soc_frac"],
                            "coef": _ols(_regression_design(s), o, f"season {name}")}
        elif method in LEVEL_METHODS:
            days = s.unique(pl.col("interval_start_utc").dt.date(), keep="first")
            params[name] = {"level": _level_fit(method, days, f"season {name} level"),
                            "dev_terms": list(DEV_FEATURES),
                            "dev_coef": _ols(_dev_design(s), s["observed_dev"].to_numpy(), f"season {name}"),
                            "days": days.height}
            fitted = (_level_apply(s["model_day"].to_numpy(), params[name]["level"])
                      + _dev_design(s) @ np.asarray(params[name]["dev_coef"]))
            params[name]["adder"] = _adder_fit(s, o - fitted, settings)
        elif method in STATE_SHAPE_METHODS:
            days = s.unique(pl.col("interval_start_utc").dt.date(), keep="first")
            params[name] = {"level": _qm_curve(days["model_day"].to_numpy(), days["observed_day"].to_numpy(),
                                               int(settings["knots"])),
                            "dev_terms": list(DEV_FEATURES),
                            "dev_coef": _ols(_dev_design(s), s["observed_dev"].to_numpy(), f"season {name}"),
                            "days": days.height}
            if method == "daily_shape_state_adder":   # plus the scarcity/surplus adder on its residuals
                fitted = (_qm_apply(s["model_day"].to_numpy(), params[name]["level"])
                          + _dev_design(s) @ np.asarray(params[name]["dev_coef"]))
                params[name]["adder"] = _adder_fit(s, o - fitted, settings)
        else:  # scarcity_adder: daily_shape_mapping plus a mean in-sample residual per state bin
            base = _dsm_params(s, int(settings["knots"]))
            fitted = _qm_apply(s["model_day"].to_numpy(), base["level"]) + _qm_apply(s["model_dev"].to_numpy(), base["shape"])
            params[name] = {**base, "adder": _adder_fit(s, o - fitted, settings)}
        params[name]["hours"] = s.height
    extra = tuple(c for c in STATE_INPUTS if method in STATE_METHODS)
    return {"calibration_version": cfg["calibration_version"], "code_version": CODE_VERSION, "method": method,
            "zone": zone, "fit_years": sorted(fit_years), "seasons": cfg["seasons"],
            "settings": settings, "training_hours": pairs.height,
            "training_hash_columns": ["interval_start_utc", "model", "observed", *extra],
            "training_pairs_sha256": pairs_hash(pairs, extra), "params": params}


def apply(artefact: dict, model: pl.DataFrame) -> pl.DataFrame:
    """model: (interval_start_utc, model[, state columns for system-state methods]) -> same rows
    plus `calibrated`. Never fills."""
    method = artefact["method"]
    if artefact.get("code_version") not in COMPATIBLE_CODE_VERSIONS:
        raise ValueError(f"artefact code_version {artefact.get('code_version')!r} not in {COMPATIBLE_CODE_VERSIONS}")
    if model["model"].is_null().any() or not bool(model["model"].is_finite().all()):
        raise ValueError("model prices contain a missing or non-finite value (never filled)")
    months = season_of(artefact["seasons"])
    df = _with_season(model, months)
    if method in STATE_METHODS:
        df = state_features(df)
    out = np.empty(df.height)
    seasons = df["season"].to_numpy()
    x = df["model"].to_numpy()
    unfitted = set(seasons.tolist()) - set(artefact["params"])
    if unfitted:
        raise ValueError(f"no fitted parameters for seasons {sorted(unfitted)}")
    if method in DAILY_METHODS:
        parts = _daily_parts(df, ["model"] + (list(DEV_FEATURES[1:]) if method in STATE_SHAPE_METHODS else []))
        short = parts.filter(pl.col("day_hours") != 24)
        if short.height:
            raise ValueError(f"{method} needs complete UTC days; {short['interval_start_utc'].dt.date().n_unique()} "
                             "day(s) incomplete (never filled)")
        level, dev = parts["model_day"].to_numpy(), parts["model_dev"].to_numpy()
    for name, p in artefact["params"].items():
        sel = seasons == name
        if not sel.any():
            continue
        xs = x[sel]
        if method == "identity":
            out[sel] = xs
        elif method == "variance_scaling":
            out[sel] = p["mean_observed"] + p["scale"] * (xs - p["mean_model"])
        elif method == "quantile_mapping":
            out[sel] = _qm_apply(xs, p)
        elif method == "daily_shape_mapping":
            out[sel] = _qm_apply(level[sel], p["level"]) + _qm_apply(dev[sel], p["shape"])
        elif method == "regression_system_state":
            out[sel] = _regression_design(df.filter(pl.Series(sel))) @ np.asarray(p["coef"])
        elif method in LEVEL_METHODS:
            sub = parts.filter(pl.Series(sel))
            out[sel] = (_level_apply(level[sel], p["level"]) + _dev_design(sub) @ np.asarray(p["dev_coef"])
                        + _adder_apply(sub["curt_gw"].to_numpy(), sub["spare_frac"].to_numpy(), p["adder"]))
        elif method in STATE_SHAPE_METHODS:
            sub = parts.filter(pl.Series(sel))
            out[sel] = _qm_apply(level[sel], p["level"]) + _dev_design(sub) @ np.asarray(p["dev_coef"])
            if method == "daily_shape_state_adder":
                out[sel] += _adder_apply(sub["curt_gw"].to_numpy(), sub["spare_frac"].to_numpy(), p["adder"])
        else:
            sub = df.filter(pl.Series(sel))
            out[sel] = (_qm_apply(level[sel], p["level"]) + _qm_apply(dev[sel], p["shape"])
                        + _adder_apply(sub["curt_gw"].to_numpy(), sub["spare_frac"].to_numpy(), p["adder"]))
    return model.with_columns(pl.Series("calibrated", out))   # caller's rows and columns, in order


def daily_means(frame: pl.DataFrame, value: str, minutes: str | None) -> pl.DataFrame:
    """Time-weighted mean of `value` per local_date and the minutes present that day (`covered_min`).
    `minutes`: the interval-length column (observed prices, 15 or 60), or None for hourly model rows.
    Used by the lt-cal-3 level check, which compares days only when both sides cover the whole day."""
    if minutes is None:
        frame, minutes = frame.with_columns(pl.lit(60).alias("_min")), "_min"
    w = pl.col(minutes)
    agg = frame.group_by("local_date").agg((pl.col(value) * w).sum().alias("_s"), w.sum().alias("covered_min"))
    return agg.with_columns((pl.col("_s") / pl.col("covered_min")).alias(value)).drop("_s").sort("local_date")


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
