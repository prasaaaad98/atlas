"""Monthly cross-market internal report: markdown generated from gold tables only (C8).

Why it exists: PHASE_C_PLAN.md C8. One page per month comparing the launch zones: the 1h/2h/4h
index with its bands and capture ratios, TB spreads, price statistics including negative-price
frequency, and the differences between zones, stated from the numbers (no model, no LLM text).
Who calls it: defs/sim_report.py (Atlas task `report_entsoe_monthly`), tests, `make demo-c8`.
Invariants:
  - every number comes from an input table read by the caller (hash-checked there) and the
    traceability section lists each input's asset, partition and content hash plus the
    methodology version(s) on the index rows;
  - the page says "Internal: not for distribution" at the top and the bottom; asking for a public
    page goes through the publishing gate (sim/publishing.require_public) and is refused for any
    zone whose derived_index is not true;
  - the same inputs give the same bytes (no timestamps, sorted rows, fixed number formats).
"""

from __future__ import annotations

from datetime import date

import polars as pl

from atlas_pipelines.sim import publishing

REPORT_VERSION = "report-1"
INTERNAL = "**Internal: not for distribution.** ENTSO-E-derived research output; publishing gate not passed."
HEADLINE_SPEC = "rep-2h-v1"


def _f(x, fmt="{:,.0f}"):
    return "-" if x is None else fmt.format(x)


def price_stats(prices: pl.DataFrame) -> dict:
    """Time-weighted statistics over the month's silver intervals (only the days present)."""
    if prices.is_empty():
        return {"days": 0}
    w = prices["interval_minutes"].cast(pl.Float64)
    p = prices["price"]
    return {"days": prices["local_date"].n_unique(), "mean": float((p * w).sum() / w.sum()),
            "min": float(p.min()), "max": float(p.max()),
            "negative_share": float(w.filter(p < 0).sum() / w.sum()),
            "negative_days": prices.filter(pl.col("price") < 0)["local_date"].n_unique()}


def build(month: date, zones: list[str], inputs: dict[str, dict], market, trace: list[dict],
          public: bool = False) -> str:
    """inputs[zone] = {"index": index_monthly rows for the month, "trail": index_monthly rows for up to
    12 months to the month, "spreads": spread_index rows for the month's days, "prices": silver rows}."""
    if public:
        publishing.require_public(market, zones)   # raises PublishingError; internal is always allowed
    L = [f"# Battery revenue, cross-market: {month:%Y-%m}", "", INTERNAL, "",
         "Day-ahead (SDAC) arbitrage only, simulated 1 MW price-taker battery per zone; no reserves, intraday or "
         "balancing revenue. Upper band = perfect foresight (an upper bound); lower band = a naive forecast known at "
         "gate closure, paid at actual prices. EUR unless marked. One index per zone; no cross-zone average.", ""]

    L += ["## 1. Index, EUR/MW for the month", "",
          "| zone | spec | upper | lower | lower forecaster | capture | upper EUR/MW-yr | upper USD/MW | days | complete |",
          "|---|---|---|---|---|---|---|---|---|---|"]
    headline = {}
    for z in zones:
        idx = inputs[z]["index"]
        for spec in sorted(idx["spec_id"].unique().to_list()) if idx.height else []:
            up = idx.filter((pl.col("spec_id") == spec) & (pl.col("band") == "upper")).row(0, named=True)
            lo_rows = idx.filter((pl.col("spec_id") == spec) & (pl.col("band") == "lower"))
            lo = lo_rows.row(0, named=True) if lo_rows.height else {}
            if spec == HEADLINE_SPEC:
                headline[z] = (up, lo)
            L.append(f"| {z} | {spec} | {_f(up['revenue_per_mw_eur'])} | {_f(lo.get('revenue_per_mw_eur'))} | "
                     f"{lo.get('foresight', '-')} | {_f(up['capture_ratio'], '{:.0%}')} | "
                     f"{_f(up['annualised_per_mw_eur'])} | {_f(up['revenue_per_mw_usd'])} | "
                     f"{up['days_included']}/{up['days_in_month']} | {'yes' if up['complete'] else 'no'} |")
        if not idx.height:
            L.append(f"| {z} | - | no index for this month | | | | | | | |")

    L += ["", "## 2. Top-bottom spreads, EUR/MWh (mean over the month's days)", "",
          "| zone | TB1 | TB2 | TB4 | days |", "|---|---|---|---|---|"]
    tb2 = {}
    for z in zones:
        sp = inputs[z]["spreads"]
        means = {r["product"]: r["m"] for r in sp.group_by("product").agg(pl.col("spread_per_mwh").mean().alias("m"))
                 .iter_rows(named=True)} if sp.height else {}
        tb2[z] = means.get("tb2")
        L.append(f"| {z} | {_f(means.get('tb1'), '{:.2f}')} | {_f(means.get('tb2'), '{:.2f}')} | "
                 f"{_f(means.get('tb4'), '{:.2f}')} | {sp['local_date'].n_unique() if sp.height else 0} |")

    L += ["", "## 3. Day-ahead prices, EUR/MWh", "",
          "| zone | mean (time-weighted) | min | max | negative-price share of time | days with a negative price | days |",
          "|---|---|---|---|---|---|---|"]
    neg = {}
    for z in zones:
        s = price_stats(inputs[z]["prices"])
        neg[z] = s.get("negative_share")
        L.append(f"| {z} | {_f(s.get('mean'), '{:.2f}')} | {_f(s.get('min'), '{:.2f}')} | {_f(s.get('max'), '{:.2f}')} | "
                 f"{_f(s.get('negative_share'), '{:.1%}')} | {s.get('negative_days', 0)} | {s['days']} |")

    L += ["", "## 4. Differences between zones (stated from the tables above)", ""]
    L += differences(headline, tb2, neg)

    L += ["", f"## 5. Last 12 months, {HEADLINE_SPEC}, EUR/MW (upper / lower)", ""]
    months = sorted({m for z in zones for m in inputs[z]["trail"]["month"].to_list()}) if zones else []
    L += ["| month | " + " | ".join(zones) + " |", "|---" * (len(zones) + 1) + "|"]
    for m in months:
        cells = []
        for z in zones:
            t = inputs[z]["trail"].filter((pl.col("month") == m) & (pl.col("spec_id") == HEADLINE_SPEC))
            u = t.filter(pl.col("band") == "upper")["revenue_per_mw_eur"].to_list()
            lw = t.filter(pl.col("band") == "lower")["revenue_per_mw_eur"].to_list()
            inc = t.filter(pl.col("band") == "upper")["complete"].to_list()
            mark = "" if (inc and inc[0]) else " (incomplete)" if inc else ""
            cells.append(f"{_f(u[0] if u else None)} / {_f(lw[0] if lw else None)}{mark}")
        L.append(f"| {m:%Y-%m} | " + " | ".join(cells) + " |")

    versions = sorted({v for z in zones for v in inputs[z]["index"]["methodology_version"].to_list()}) if zones else []
    L += ["", "## Traceability", "",
          f"Methodology version(s) on the index rows: {', '.join(versions) or 'none'}. Report code: {REPORT_VERSION}.", "",
          "| input asset | partition | content hash |", "|---|---|---|"]
    L += [f"| {t['asset']} | {t['partition']} | {t['hash']} |" for t in sorted(trace, key=lambda t: (t['asset'], t['partition']))]
    L += ["", INTERNAL, ""]
    return "\n".join(L)


def differences(headline: dict, tb2: dict, neg: dict) -> list[str]:
    """Plain comparisons: zone orders and extremes. Never a causal claim the numbers can't carry."""
    out = []
    upper = {z: v[0]["revenue_per_mw_eur"] for z, v in headline.items()}
    if len(upper) >= 2:
        by_index = sorted(upper, key=lambda z: (-upper[z], z))
        out.append(f"- {HEADLINE_SPEC} upper band, highest to lowest: " + " > ".join(
            f"{z} ({upper[z]:,.0f})" for z in by_index) + ".")
        have = [z for z in by_index if tb2.get(z) is not None]
        by_tb2 = sorted(have, key=lambda z: (-tb2[z], z))
        if len(have) == len(by_index):
            same = by_tb2 == by_index
            out.append("- Mean TB2 spread, highest to lowest: " + " > ".join(f"{z} ({tb2[z]:.2f})" for z in by_tb2)
                       + (". Same order as the index: this month the zones' revenue differences track their daily "
                          "two-hour spreads." if same else
                          ". A different order from the index: within-day price shape beyond the two-hour spread "
                          "(several peaks, negative prices, the cycle cap) moves revenue apart from TB2."))
    caps = {z: v[0]["capture_ratio"] for z, v in headline.items() if v[0]["capture_ratio"] is not None}
    if caps:
        lo_z, hi_z = min(caps, key=lambda z: (caps[z], z)), max(caps, key=lambda z: (caps[z], z))
        out.append(f"- Capture ratio (lower ÷ upper), {HEADLINE_SPEC}: highest {hi_z} ({caps[hi_z]:.0%}), lowest "
                   f"{lo_z} ({caps[lo_z]:.0%}); a lower ratio means yesterday's (or last week's) price shape was a "
                   "weaker guide to the day.")
    negs = {z: v for z, v in neg.items() if v is not None}
    if negs and max(negs.values()) > 0:
        z = max(negs, key=lambda k: (negs[k], k))
        out.append(f"- Most negative-price time: {z} ({negs[z]:.1%} of the month); a battery is paid to charge then.")
    return out or ["- Fewer than two zones have an index this month; no comparison."]
