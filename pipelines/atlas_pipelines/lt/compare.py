"""Compare a solved system model's zone prices with observed day-ahead prices (LT-E1/E2).

Why: a long-term model is only useful for batteries if its hourly price SHAPE and the battery
margin it implies resemble reality. This is the check run the moment a benchmark solve ends.
Who calls it: defs/lt_benchmark.py (Atlas task) and scripts/lt_compare_week.py (by hand).
Pure functions over polars frames; no lake, Atlas or PyPSA imports.

Invariants:
- exactly the expected hours on both sides (same UTC starts, finite prices); otherwise fail;
- every Atlas zone maps to exactly one model bus present in the export; nothing averaged/filled;
- daily spreads and battery margins only on COMPLETE local days of the market time zone;
- battery runs reuse sim.run_day: perfect foresight on observed prices (the upper benchmark),
  perfect foresight on model prices (what the model says a battery earns), and dispatch decided
  on model prices but settled at observed prices (is the model's shape tradable?).
Results are research diagnostics for one week, not accuracy claims.
"""

from __future__ import annotations

import math
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import polars as pl

from atlas_pipelines.core.task import CheckResult
from atlas_pipelines.sim.run import run_day

VERSION = "lt-compare-1"


def parse_export(rows: list[dict]) -> pl.DataFrame:
    """prices.csv rows from scripts/lt_export_network.py -> (interval_start_utc, bus, price).
    Snapshots are naive UTC in PyPSA-Eur; a blank price stays null (reported later)."""
    return pl.DataFrame({
        "interval_start_utc": [datetime.fromisoformat(r["snapshot_utc"]).replace(tzinfo=timezone.utc) for r in rows],
        "bus": [r["bus"] for r in rows],
        "price": [float(r["price"]) if r["price"] not in ("", None) else None for r in rows],
    }, schema={"interval_start_utc": pl.Datetime("us", "UTC"), "bus": pl.String, "price": pl.Float64})


STATE_COLUMNS = ("load_mw", "vre_available_mw", "vre_dispatch_mw", "conv_available_mw", "conv_dispatch_mw",
                 "storage_dispatch_mw", "storage_soc_mwh", "storage_energy_mwh", "link_net_import_mw",
                 "ac_net_import_implied_mw")


def parse_state(rows: list[dict]) -> pl.DataFrame:
    """state.csv rows (lt-export-2) -> one row per (interval_start_utc, bus) with the exported
    columns and the derived system-state fields E3 calibration uses:
    residual_load_mw = load - available variable renewables (before curtailment);
    spare_capacity_mw = conventional available - conventional dispatched (scarcity margin);
    vre_curtailment_mw = available - dispatched variable renewables (renewable surplus);
    storage_soc_frac = state of charge / energy capacity (null where the bus has no storage).
    A blank cell is an error, never a zero."""
    if not rows:
        raise ValueError("state.csv has no rows")
    missing = [c for c in STATE_COLUMNS if c not in rows[0]]
    if missing:
        raise ValueError(f"state.csv lacks columns {missing}")
    data = {"interval_start_utc": [datetime.fromisoformat(r["snapshot_utc"]).replace(tzinfo=timezone.utc) for r in rows],
            "bus": [r["bus"] for r in rows]}
    for col in STATE_COLUMNS:
        data[col] = [float(r[col]) for r in rows]          # ValueError on a blank: nothing is filled
    df = pl.DataFrame(data, schema={"interval_start_utc": pl.Datetime("us", "UTC"), "bus": pl.String,
                                    **{c: pl.Float64 for c in STATE_COLUMNS}})
    return df.with_columns(
        (pl.col("load_mw") - pl.col("vre_available_mw")).alias("residual_load_mw"),
        (pl.col("conv_available_mw") - pl.col("conv_dispatch_mw")).alias("spare_capacity_mw"),
        (pl.col("vre_available_mw") - pl.col("vre_dispatch_mw")).alias("vre_curtailment_mw"),
        pl.when(pl.col("storage_energy_mwh") > 0).then(pl.col("storage_soc_mwh") / pl.col("storage_energy_mwh"))
          .otherwise(None).alias("storage_soc_frac"),
    )


def join_zone(model: pl.DataFrame, observed: pl.DataFrame, zone: str, bus: str,
              first_utc: datetime, hours: int) -> tuple[pl.DataFrame, list[CheckResult]]:
    """One zone's hourly model vs observed prices on the expected UTC hours."""
    expected = [first_utc + timedelta(hours=i) for i in range(hours)]
    # Both sides are cut to the configured window; every window hour must then be present once.
    window = (pl.col("interval_start_utc") >= expected[0]) & (pl.col("interval_start_utc") <= expected[-1])
    has_bus = model.filter(pl.col("bus") == bus).height > 0
    m = model.filter((pl.col("bus") == bus) & window).sort("interval_start_utc")
    o = observed.filter(window).sort("interval_start_utc")
    checks = [
        CheckResult("model_bus_present", "blocking", has_bus, {"zone": zone, "bus": bus}),
        CheckResult("model_hours_complete", "blocking",
                    m["interval_start_utc"].to_list() == expected and m["price"].null_count() == 0
                    and bool(m["price"].is_finite().all()) if m.height else False,
                    {"zone": zone, "rows": m.height, "expected": hours}),
        CheckResult("observed_hours_complete", "blocking",
                    o["interval_start_utc"].to_list() == expected and bool(o["interval_minutes"].eq(60).all())
                    and o["price"].null_count() == 0 if o.height else False,
                    {"zone": zone, "rows": o.height, "expected": hours}),
    ]
    if not all(c.passed for c in checks):
        return pl.DataFrame(), checks
    joined = o.select("market", "zone", "currency", "local_date", "interval_start_utc", "interval_minutes",
                      pl.col("price").alias("observed")).with_columns(pl.Series("model", m["price"].to_list()))
    return joined, checks


def load_mask(doc: dict) -> set[datetime]:
    """UTC hours whose model input was estimated (masked_hours.json from lt_demand_gap_fetch estimate).
    The model is one coupled system, so an estimated input in any country masks that hour in every zone."""
    hours = doc.get("hours_utc")
    if not isinstance(hours, list):
        raise ValueError("masked hours file has no hours_utc list")
    return {datetime.fromisoformat(h["utc"]).replace(tzinfo=timezone.utc) for h in hours}


def apply_mask(joined: pl.DataFrame, masked: set[datetime]) -> tuple[pl.DataFrame, int]:
    """Drop masked hours after the full-window checks. Days containing one are then incomplete,
    so complete_days() also removes them from daily spreads and battery margins."""
    if not masked:
        return joined, 0
    keep = joined.filter(~pl.col("interval_start_utc").is_in(sorted(masked)))
    return keep, joined.height - keep.height


def hourly_metrics(joined: pl.DataFrame) -> dict:
    """Error and shape statistics over every compared hour (EUR/MWh)."""
    o, m = joined["observed"], joined["model"]
    err = m - o
    corr = pl.DataFrame({"o": o, "m": m}).select(pl.corr("o", "m")).item()
    rank = pl.DataFrame({"o": o.rank(), "m": m.rank()}).select(pl.corr("o", "m")).item()
    return {"hours": joined.height, "mean_observed": o.mean(), "mean_model": m.mean(), "bias": err.mean(),
            "mae": err.abs().mean(), "rmse": math.sqrt((err ** 2).mean()), "pearson": corr, "spearman": rank,
            "std_observed": o.std(), "std_model": m.std(),
            "negative_hours_observed": int((o < 0).sum()), "negative_hours_model": int((m < 0).sum())}


def complete_days(joined: pl.DataFrame, tz: str) -> list[date]:
    """Local days whose every hour is in the comparison window (a DST day has 23 or 25)."""
    zone = ZoneInfo(tz)
    have = set(joined["interval_start_utc"].to_list())
    days = []
    for d in sorted(set(joined["local_date"].to_list())):
        a = datetime.combine(d, datetime.min.time(), zone).astimezone(timezone.utc)
        b = datetime.combine(d + timedelta(days=1), datetime.min.time(), zone).astimezone(timezone.utc)
        n = int((b - a).total_seconds() // 3600)
        if all(a + timedelta(hours=i) in have for i in range(n)):
            days.append(d)
    return days


def _top_bottom(values: list[float], k: int) -> float:
    s = sorted(values)
    return sum(s[-k:]) / k - sum(s[:k]) / k


def daily_rows(joined: pl.DataFrame, days: list[date], specs: list, input_ids: list[str]) -> tuple[pl.DataFrame, list[CheckResult]]:
    """Per complete local day: mean, TB1/TB2/TB4 spreads and battery margins, model vs observed."""
    rows = []
    # One check per (simulator check, run kind) aggregated over days: a year of per-day records
    # (~16k) exceeds the control plane's 1 MiB completion body. Passed only if every day passed;
    # failing days are listed (first 20) so nothing is hidden.
    agg: dict[str, dict] = {}
    for d in days:
        day = joined.filter(pl.col("local_date") == d).sort("interval_start_utc")
        obs, mod = day["observed"].to_list(), day["model"].to_list()
        observed = day.select("market", "zone", "currency", "local_date", "interval_start_utc", "interval_minutes",
                              pl.col("observed").alias("price"))
        model = observed.with_columns(pl.Series("price", mod))
        n = day.height
        runs = {
            "perfect_observed": run_day(observed, observed, specs, "perfect", d, n, input_ids),
            "perfect_model": run_day(model, model, specs, "perfect", d, n, input_ids,
                                     price_source="scenario", scenario_id="lt-benchmark"),
            "model_decided_settled_observed": run_day(model, observed, specs, "model", d, n, input_ids),
        }
        margin = {}
        for label, (_, daily, cks) in runs.items():
            for c in cks:
                a = agg.setdefault(f"{c.check_name}:{label}", {"severity": c.severity, "days": set(), "results": 0, "failed": []})
                a["days"].add(d)
                a["results"] += 1
                if not c.passed:
                    a["failed"].append({"day": str(d), **c.metrics})
            for r in daily.iter_rows(named=True):
                margin[(label, r["spec_id"])] = r["revenue"]
        for spec in specs:
            po = margin.get(("perfect_observed", spec.spec_id))
            rows.append({
                "zone": day["zone"][0], "local_date": d, "spec_id": spec.spec_id,
                "mean_observed": sum(obs) / n, "mean_model": sum(mod) / n,
                **{f"tb{k}_{side}": _top_bottom(v, k) for k in (1, 2, 4) for side, v in (("observed", obs), ("model", mod))},
                "margin_perfect_observed": po,
                "margin_perfect_model": margin.get(("perfect_model", spec.spec_id)),
                "margin_model_decided": margin.get(("model_decided_settled_observed", spec.spec_id)),
            })
    checks = [CheckResult(name, a["severity"], not a["failed"],
                          {"days_checked": len(a["days"]), "results_checked": a["results"],
                           "results_failed": len(a["failed"]), "failed_first20": a["failed"][:20]})
              for name, a in agg.items()]
    return pl.DataFrame(rows), checks


def summarise(daily: pl.DataFrame) -> pl.DataFrame:
    """Week totals per zone and battery; capture = model-decided / perfect-observed margin."""
    if daily.is_empty():
        return pl.DataFrame()
    return (daily.group_by("zone", "spec_id").agg(
        pl.len().alias("days"),
        pl.col("margin_perfect_observed").sum(), pl.col("margin_perfect_model").sum(),
        pl.col("margin_model_decided").sum(),
        pl.col("tb2_observed").mean(), pl.col("tb2_model").mean())
        .with_columns((pl.col("margin_model_decided") / pl.col("margin_perfect_observed")).alias("capture"),
                      (pl.col("margin_perfect_model") / pl.col("margin_perfect_observed")).alias("model_margin_ratio"))
        .sort("zone", "spec_id"))


# --- hindcast battery revenue vs the Phase C index (E2, ADR-E09) ---------------------------------
# Why: battery revenue is the pass rule of Phase E. The validation daily rows already hold the
# simulator's margins on model and observed prices; this turns them into per-year metrics and
# proves the observed side IS the published index (same simulator, same prices, same days), so a
# model-vs-index error is not an artefact of a second revenue calculation.

EVAL_VERSION = "lt-hindcast-eval-1"


def hindcast_eval(daily: pl.DataFrame, index: pl.DataFrame, zone: str, year: int,
                  tol_eur_per_day: float = 0.01) -> tuple[pl.DataFrame, list[CheckResult]]:
    """daily: validation daily rows (compare.daily_rows) for one run. index: gold.sim_daily rows of
    the zone for the calendar year (all foresights; perfect/actual is selected here).
    Returns long rows (zone, year, spec_id, metric, value) and checks:
    - index_rows_unique (blocking): one perfect/actual row per day and spec;
    - index_covers_compared_days (blocking): every compared day has an index row (never filled);
    - index_reconciles (blocking): observed-price revenue = index revenue on the same days, within
      tol_eur_per_day x days (rounding only)."""
    d = daily.filter((pl.col("zone") == zone) & (pl.col("local_date").dt.year() == year))
    idx = index.filter((pl.col("foresight") == "perfect") & (pl.col("price_source") == "actual")
                       & (pl.col("local_date").dt.year() == year))
    dup = idx.group_by("local_date", "spec_id").len().filter(pl.col("len") > 1)
    checks = [CheckResult("index_rows_unique", "blocking", dup.is_empty(),
                          {"duplicates_first20": [str(r) for r in dup.head(20).rows()]})]
    rows, recon = [], {}
    for spec in sorted(set(d["spec_id"])):
        ds = d.filter(pl.col("spec_id") == spec)
        ix = idx.filter(pl.col("spec_id") == spec)
        days = set(ds["local_date"])
        have = set(ix["local_date"])
        missing = sorted(days - have)
        if missing:
            checks.append(CheckResult("index_covers_compared_days", "blocking", False,
                                      {"spec_id": spec, "missing_first20": [str(x) for x in missing[:20]],
                                       "missing": len(missing)}))
            continue
        obs = float(ds["margin_perfect_observed"].sum())
        mod = float(ds["margin_perfect_model"].sum())
        dec = float(ds["margin_model_decided"].sum())
        idx_same = float(ix.filter(pl.col("local_date").is_in(list(days)))["revenue"].sum())
        recon[spec] = {"observed": round(obs, 4), "index": round(idx_same, 4), "days": len(days),
                       "ok": abs(obs - idx_same) <= tol_eur_per_day * len(days)}
        metrics = {
            "days_compared": len(days), "index_days": ix.height, "days_excluded": ix.height - len(days),
            "revenue_observed_perfect_eur_per_mw": obs, "revenue_model_perfect_eur_per_mw": mod,
            "revenue_model_decided_eur_per_mw": dec, "index_revenue_same_days_eur_per_mw": idx_same,
            "index_revenue_year_eur_per_mw": float(ix["revenue"].sum()),
            "revenue_error_model_vs_observed": mod / obs - 1 if obs else None,
            "capture_model_decided": dec / obs if obs else None,
            "tb2_ratio_model_to_observed": float(ds["tb2_model"].mean() / ds["tb2_observed"].mean()),
        }
        rows += [{"zone": zone, "year": year, "spec_id": spec, "metric": k, "value": None if v is None else float(v)}
                 for k, v in metrics.items()]
    if d.is_empty():
        checks.append(CheckResult("days_compared", "blocking", False, {"zone": zone, "year": year}))
    checks.append(CheckResult("index_reconciles", "blocking", bool(recon) and all(v["ok"] for v in recon.values()), recon))
    if not d.is_empty():
        one = d.unique("local_date")
        smape = (2 * (one["mean_model"] - one["mean_observed"]).abs()
                 / (one["mean_model"].abs() + one["mean_observed"].abs())).mean()
        rows.append({"zone": zone, "year": year, "spec_id": None, "metric": "daily_price_smape", "value": float(smape)})
    return pl.DataFrame(rows, schema={"zone": pl.Utf8, "year": pl.Int32, "spec_id": pl.Utf8,
                                      "metric": pl.Utf8, "value": pl.Float64}), checks
