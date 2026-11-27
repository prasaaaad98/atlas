"""Virtual-battery index for one zone and month: daily and monthly values, bands, EUR and USD (C5).

Why it exists: turns gold.sim_daily rows into the published series (PHASE_C_PLAN.md §4.4;
methodology vbi-1, owner answers 2026-11-27):
  - upper band = perfect foresight; lower band = ONE naive forecaster per zone, spec and month,
    fixed by rule before results (Q6): the one with the higher realistic revenue over the 90 days
    before the month, counting only days where both forecasters have a result; persistence while
    fewer than 90 such days exist, and on a tie;
  - a day enters a band only if that band has a result that day (completeness via ADR-B10;
    nothing is filled); a month is `complete` only when every day is included (Q9);
    annualised = month sum ÷ days included × 365;
  - capture ratio = lower ÷ upper over the days the lower band has;
  - USD = EUR × the ECB rate of the delivery date, or the latest earlier published rate (Q10),
    with that rate's date on every row; a gap of more than MAX_FX_GAP_DAYS blocks.
Who calls it: defs/sim_index.py, tests, `make demo-c5`. Runner-agnostic.
"""

from __future__ import annotations

import calendar
from bisect import bisect_right
from datetime import date, timedelta

import polars as pl

from atlas_pipelines.core.schemas import INDEX_DAILY, INDEX_MONTHLY, schema_check
from atlas_pipelines.core.task import CheckResult

METHODOLOGY_VERSION = "vbi-1"   # methodology v1 (docs/methodology/virtual-battery-index-v1.md); v0 was the C0 draft
LOWER_CANDIDATES = ("persistence", "weekday_lag7")
WINDOW_DAYS = 90
MAX_FX_GAP_DAYS = 7   # longest normal ECB gap is a 4-day Easter weekend; more means missing data


def month_days(month_start: date) -> list[date]:
    n = calendar.monthrange(month_start.year, month_start.month)[1]
    return [month_start + timedelta(days=i) for i in range(n)]


def choose_lower(daily: pl.DataFrame, spec_id: str, month_start: date) -> tuple[str, dict]:
    lo = month_start - timedelta(days=WINDOW_DAYS)
    w = daily.filter((pl.col("spec_id") == spec_id) & (pl.col("local_date") >= lo) & (pl.col("local_date") < month_start))
    by = {f: dict(zip(g["local_date"], g["revenue"])) for f in LOWER_CANDIDATES
          for g in [w.filter(pl.col("foresight") == f)]}
    both = sorted(set(by["persistence"]) & set(by["weekday_lag7"]))
    sums = {f: sum(by[f][d] for d in both) for f in LOWER_CANDIDATES}
    if len(both) < WINDOW_DAYS:
        return "persistence", {"window_days_with_both": len(both), "rule": "fewer than 90 days: persistence"}
    pick = "weekday_lag7" if sums["weekday_lag7"] > sums["persistence"] else "persistence"
    return pick, {"window_days_with_both": len(both), "sums": {k: round(v, 4) for k, v in sums.items()}}


def fx_lookup(rates: pl.DataFrame):
    days = rates.sort("rate_date")["rate_date"].to_list()
    vals = rates.sort("rate_date")["rate"].to_list()

    def at(d: date):
        i = bisect_right(days, d) - 1
        return (days[i], vals[i]) if i >= 0 else (None, None)
    return at


def build(daily: pl.DataFrame, rates: pl.DataFrame, market: str, zone: str, month_start: date,
          power_mw: dict[str, float]) -> tuple[pl.DataFrame, pl.DataFrame, list[CheckResult]]:
    """daily: gold.sim_daily rows for the zone covering the month and the 90 days before it.
    rates: silver.fx_rates rows (USD per EUR) up to the month's end. power_mw: {spec_id: MW}.
    Index tables stay actual-only (PHASE_C_PLAN.md §4.6): any sim row not paid at actual prices
    (a scenario or forecast result, or an old row without the label) blocks the month."""
    not_actual = (daily.height if "price_source" not in daily.columns
                  else daily.filter(pl.col("price_source").is_null() | (pl.col("price_source") != "actual")).height)
    if not_actual:
        return (pl.DataFrame(), pl.DataFrame(),
                [CheckResult("index_inputs_actual_only", "blocking", False, {"rows_not_actual": not_actual})])
    days = month_days(month_start)
    fx_at = fx_lookup(rates)
    currencies = sorted(set(daily["currency"].unique().to_list()))
    choice, out_d, out_m, stale = {}, [], [], []
    month = daily.filter(pl.col("local_date").is_in(days))
    for spec_id in sorted(power_mw):
        lower, why = choose_lower(daily, spec_id, month_start)
        choice[spec_id] = {"lower": lower, **why}
        per_band = {}
        for band, foresight in (("upper", "perfect"), ("lower", lower)):
            rows = {r["local_date"]: r for r in month.filter((pl.col("spec_id") == spec_id) & (pl.col("foresight") == foresight))
                    .iter_rows(named=True)}
            per_band[band] = rows
            for d in days:
                r = rows.get(d)
                fx_date, rate = fx_at(d)
                if r is not None and (fx_date is None or (d - fx_date).days > MAX_FX_GAP_DAYS):
                    stale.append(str(d))
                eur = None if r is None else r["revenue"] / power_mw[spec_id]
                out_d.append({"market": market, "zone": zone, "local_date": d, "spec_id": spec_id, "band": band,
                              "foresight": foresight, "complete": r is not None,
                              "revenue_per_mw_eur": None if eur is None else round(eur, 4),
                              "revenue_per_mw_usd": None if eur is None or rate is None else round(eur * rate, 4),
                              "fx_rate_usd_per_eur": rate, "fx_rate_date": fx_date, "methodology_version": METHODOLOGY_VERSION})
        up, lo = per_band["upper"], per_band["lower"]
        for band, rows in per_band.items():
            n = len(rows)
            eur = sum(r["revenue"] for r in rows.values()) / power_mw[spec_id]
            usd = sum(r["revenue"] / power_mw[spec_id] * (fx_at(d)[1] or float("nan")) for d, r in rows.items())
            shared = [d for d in lo if d in up]
            up_shared = sum(up[d]["revenue"] for d in shared)
            out_m.append({"market": market, "zone": zone, "month": month_start, "spec_id": spec_id, "band": band,
                          "foresight": "perfect" if band == "upper" else lower, "days_included": n, "days_in_month": len(days),
                          "complete": n == len(days), "revenue_per_mw_eur": round(eur, 4), "revenue_per_mw_usd": round(usd, 4) if n else 0.0,
                          "annualised_per_mw_eur": round(eur / n * 365, 4) if n else None,
                          "annualised_per_mw_usd": round(usd / n * 365, 4) if n else None,
                          "capture_ratio": (round(sum(lo[d]["revenue"] for d in shared) / up_shared, 6) if up_shared > 0 else None),
                          "methodology_version": METHODOLOGY_VERSION})
    d_df = pl.DataFrame(out_d, schema={c: t for c, (t, _) in INDEX_DAILY.items()})
    m_df = pl.DataFrame(out_m, schema={c: t for c, (t, _) in INDEX_MONTHLY.items()})
    checks = [
        CheckResult("currency_is_eur", "blocking", currencies in ([], ["EUR"]), {"found": currencies}),
        CheckResult("fx_rate_recent", "blocking", not stale, {"days_without_rate_within_7d": sorted(set(stale))[:10]}),
        CheckResult("lower_band_rule", "warn", True, choice),
        schema_check(d_df, INDEX_DAILY, "index_daily"),
        schema_check(m_df, INDEX_MONTHLY, "index_monthly"),
        CheckResult("month_complete", "warn", bool(m_df["complete"].all()) if m_df.height else False,
                    {"days_included": {f"{r['spec_id']}/{r['band']}": r["days_included"] for r in m_df.iter_rows(named=True)}}),
    ]
    return d_df, m_df, checks
