"""C7 comparisons (PHASE_C_PLAN.md §5.5): our numbers computed to match published definitions.

Why: docs/methodology/comparisons.md lists external figures the owner supplied on 2026-11-27
(Tier 1: day-ahead spreads; Tier 2: day-ahead-only battery revenue). This computes OUR side with the
same definition where it is stated, and says where it is assumed. Read-only, through Atlas's current
pointers (hash-checked). Every row reports the days it covers; a period with missing days is
marked partial, never filled. Writes reports/comparisons/c7_compare.md (internal).
Usage: python scripts/c7_compare.py LAKE
"""

import sys
from dataclasses import replace
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import polars as pl

from atlas_pipelines.cli import price_loader
from atlas_pipelines.core.config import markets_dir
from atlas_pipelines.core.markets import load_registry
from atlas_pipelines.defs.sim_entsoe import representative_specs
from atlas_pipelines.sim.optimise import solve_day

SWITCH = date(2025, 10, 1)
# AleaSoft does not publish its season months (owner, 2026-11-27): do NOT assume one. The ratio is used
# for DIRECTION only (above or below 1), checked under two common splits; it passes only if both agree.
SEASON_SPLITS = {"Apr-Sep vs Oct-Mar": ({4, 5, 6, 7, 8, 9}, {10, 11, 12, 1, 2, 3}),
                 "Jun-Aug vs Dec-Feb": ({6, 7, 8}, {12, 1, 2})}

lake = sys.argv[1]
market = load_registry(markets_dir())["entsoe"]
load = price_loader(lake, market, from_atlas=True)
first, last = date(2022, 4, 1), date(2025, 12, 31)


def hourly(df: pl.DataFrame) -> np.ndarray:
    """Hourly prices: 60-min rows as they are; 15-min rows averaged per clock hour (AleaSoft-style)."""
    df = df.sort("interval_start_utc")
    if (df["interval_minutes"] == 60).all():
        return df["price"].to_numpy()
    return (df.with_columns(pl.col("interval_start_utc").dt.truncate("1h").alias("h"))
            .group_by("h", maintain_order=True).agg(pl.col("price").mean())["price"].to_numpy())


days = [first + timedelta(days=i) for i in range((last - first).days + 1)]
tb = []   # (zone, day, tb1_hourly, tb1_native)
for zone in market.zones:
    for d in days:
        df = load(zone, d)
        if df is None:
            continue
        h = hourly(df)
        tb.append({"zone": zone, "day": d, "tb1_h": float(h.max() - h.min()),
                   "tb1_native": float(df["price"].max() - df["price"].min())})
tb = pl.DataFrame(tb).with_columns(pl.col("day").dt.year().alias("year"), pl.col("day").dt.month().alias("month"))

L = ["# C7 comparisons: our side, computed to the published definitions", "",
     "**Internal: not for distribution (ENTSO-E-derived).** External figures are as supplied by the owner "
     "(2026-11-27, with the sources named in docs/methodology/comparisons.md); not independently re-read.", "",
     "## Tier 1a: mean daily TB1 (max - min of hourly day-ahead prices), EUR/MWh", "",
     "| zone | year | days | of | TB1 hourly | TB1 native resolution | owner-supplied AleaSoft figure |", "|---|---|---|---|---|---|---|"]
ref = {("DE_LU", 2025): "about 124", ("ES", 2025): "about 98"}
for r in tb.group_by("zone", "year").agg(pl.len().alias("n"), pl.col("tb1_h").mean(), pl.col("tb1_native").mean()).sort("zone", "year").iter_rows(named=True):
    span = (date(r["year"], 12, 31) - max(date(r["year"], 1, 1), first)).days + 1
    L.append(f"| {r['zone']} | {r['year']} | {r['n']} | {span} | {r['tb1_h']:.2f} | {r['tb1_native']:.2f} | {ref.get((r['zone'], r['year']), '-')} |")

pool = tb.filter(pl.col("year").is_between(2023, 2025))
L += ["", "## Tier 1b: 2023-2025 pooled share of accumulated TB1 from the top 10% of days; seasonality direction", "",
      "Seasonality is DIRECTIONAL only (AleaSoft's season months are unpublished): our summer/winter mean-TB1 ratio under "
      "two common splits, and whether both are on the same side of 1 as AleaSoft's ratio.", "",
      "| zone | days (of 1096) | top-10% share | owner-supplied | ratio Apr-Sep/Oct-Mar | ratio Jun-Aug/Dec-Feb | AleaSoft | direction agrees |",
      "|---|---|---|---|---|---|---|---|"]
ref_top = {"ES": "18%", "DE_LU": "23%", "SE3": "29%"}
ref_sw = {"SE3": 0.60, "ES": 1.12, "DE_LU": 1.59}
for zone in market.zones:
    z = pool.filter(pl.col("zone") == zone)
    if z.is_empty():
        L.append(f"| {zone} | 0 | - | {ref_top[zone]} | - | - | {ref_sw[zone]:.2f} | - |")
        continue
    v = np.sort(z["tb1_h"].to_numpy())[::-1]
    k = max(1, int(round(0.1 * len(v))))
    ratios = []
    for summer, winter in SEASON_SPLITS.values():
        a, b = z.filter(pl.col("month").is_in(list(summer)))["tb1_h"], z.filter(pl.col("month").is_in(list(winter)))["tb1_h"]
        ratios.append(a.mean() / b.mean() if a.len() and b.len() else None)
    side = lambda r: None if r is None else r > 1  # noqa: E731
    agree = "-" if None in ratios else ("yes" if all(side(r) == side(ref_sw[zone]) for r in ratios) else "no")
    L.append(f"| {zone} | {z.height} | {v[:k].sum() / v.sum():.0%} | {ref_top[zone]} | "
             + " | ".join("-" if r is None else f"{r:.2f}" for r in ratios) + f" | {ref_sw[zone]:.2f} | {agree} |")

L += ["", "## Tier 2: ES 4 h battery, perfect foresight, 2.0 cycles/day (Modo Spain's cap), EUR/MW per year", "",
      "Our spec otherwise: 88% round trip on charging, 50% SoC at each midnight, no hurdle (methodology vbi-1). "
      "Owner-supplied reference: public Iberian TBx benchmarks quoted by Modo, about 80k EUR/MW (2024) and about 130k (2025).", "",
      "| year | days | of | sum EUR/MW | annualised EUR/MW-yr | MILP days |", "|---|---|---|---|---|---|"]
spec4 = next(s for s in representative_specs() if s.spec_id == "rep-4h-v1")
spec4_2c = replace(spec4, spec_id="rep-4h-2cyc", max_cycles_per_day=2.0)
for year in (2024, 2025):
    rev, n, milp = 0.0, 0, 0
    for d in (date(year, 1, 1) + timedelta(days=i) for i in range(366 if year % 4 == 0 else 365)):
        df = load("ES", d)
        if df is None:
            continue
        df = df.sort("interval_start_utc")
        pr, mi = df["price"].to_list(), df["interval_minutes"].to_list()
        s = solve_day(pr, mi, spec4_2c)
        rev += float(np.sum(np.asarray(pr) * (s.discharge_mw - s.charge_mw) * s.dt_h))
        n += 1
        milp += s.used_milp
    span = 366 if year % 4 == 0 else 365
    L.append(f"| {year} | {n} | {span} | {rev:,.0f} | {(rev / n * 365 if n else float('nan')):,.0f} | {milp} |")

L += ["", "## Tier 1c: Rystad's 15-minute arbitrage potential (their definition, owner-supplied 2026-11-27)", "",
      "1 MW / 1 MWh, one cycle a day, DA prices only, no efficiency or other reductions: hourly market = buy the cheapest "
      "hour, sell the dearest (max - min of hourly prices); quarter-hour market = buy the 4 cheapest quarter-hours and sell "
      "the 4 dearest (each 0.25 MWh). Charge-before-discharge ordering is not specified, so it is not imposed. Same days, "
      "hourly = the quarter-hours averaged per clock hour. Rystad: +14% on average across European markets (theoretical).", "",
      "| zone | days from 2025-10-01 | mean EUR/MW-day quarter-hour | mean hourly | uplift |", "|---|---|---|---|---|"]
for zone in market.zones:
    q, h, n = 0.0, 0.0, 0
    d = SWITCH
    while d <= date(2026, 11, 28):
        df = load(zone, d)
        d += timedelta(days=1)
        if df is None or not (df["interval_minutes"] == 15).all():
            continue
        pr = np.sort(df["price"].to_numpy())
        q += 0.25 * (pr[-4:].sum() - pr[:4].sum())
        hp = hourly(df)
        h += float(hp.max() - hp.min())
        n += 1
    L.append(f"| {zone} | {n} | {(q / n if n else float('nan')):.2f} | {(h / n if n else float('nan')):.2f} | "
             f"{(q / h - 1 if h else float('nan')):+.1%} |")

def run_spec(zone, spec, first_day, last_day):
    """Perfect-foresight revenue per local day for one spec: {day: EUR}."""
    out = {}
    d = first_day
    while d <= last_day:
        df = load(zone, d)
        if df is not None:
            df = df.sort("interval_start_utc")
            pr, mi = df["price"].to_list(), df["interval_minutes"].to_list()
            s_ = solve_day(pr, mi, spec)
            out[d] = float(np.sum(np.asarray(pr) * (s_.discharge_mw - s_.charge_mw) * s_.dt_h))
        d += timedelta(days=1)
    return out

L += ["", "## Tier 2b: RWTH / enspired ISEA Battery Revenue Index, DE_LU day-ahead only (annualised monthly revenue)", "",
      "Their parameters (owner-supplied): 1 MW; 1 h or 2 h; 1 or 2 cycles/day; 90.25% round trip; SoC 0-100%; spread-based "
      "trading under battery constraints. Ours: perfect-foresight LP with `split` efficiency (0.95 x 0.95), SoC 50% at each "
      "local midnight (their SoC rule: to confirm), no haircut. Compare with the ISEA dashboard: Annualized Monthly Revenues "
      "-> DA (download the series; owner). Only complete months are listed.", "",
      "| month | 1h 1cyc | 1h 2cyc | 2h 1cyc | 2h 2cyc | days |", "|---|---|---|---|---|---|"]
rep2 = next(s_ for s_ in representative_specs() if s_.spec_id == "rep-2h-v1")
rwth = {(dur, cyc): replace(rep2, spec_id=f"rwth-{dur}h-{cyc}c", duration_h=float(dur), max_cycles_per_day=float(cyc),
                            round_trip_efficiency=0.9025, efficiency_applied_on="split")
        for dur in (1, 2) for cyc in (1, 2)}
res = {k: run_spec("DE_LU", sp, date(2022, 4, 1), date(2026, 11, 28)) for k, sp in rwth.items()}
months = sorted({d.replace(day=1) for d in res[(1, 1)]})
for m in months:
    nxt = (m + timedelta(days=32)).replace(day=1)
    n_days = (nxt - m).days
    got = [d for d in res[(1, 1)] if m <= d < nxt]
    if len(got) != n_days:
        continue
    cells = [f"{sum(v for d, v in res[k].items() if m <= d < nxt) / n_days * 365:,.0f}" for k in ((1, 1), (1, 2), (2, 1), (2, 2))]
    L.append(f"| {m:%Y-%m} | " + " | ".join(cells) + f" | {n_days} |")

# ISEA's DA series as downloaded by the owner (2026-11-27) from battery-charts.de/revenue-index:
# system type 2 h, cycle limit 2 per day (the dashboard selection in the owner's screenshot; the CSV
# itself does not say), k EUR/MW/a, one row per month. Read as untrusted data: numbers only.
ISEA_CSV, ISEA_CONFIG = Path("reports/comparisons/isea_da.csv"), (2, 2)
if ISEA_CSV.is_file():
    import csv
    with ISEA_CSV.open(encoding="utf-8", newline="") as f:
        isea = {}
        for row in csv.DictReader(f):
            try:
                isea[date.fromisoformat(row["Date"]).replace(day=1)] = float(row["DA"]) * 1000
            except (KeyError, ValueError):
                continue
    ours = res[ISEA_CONFIG]
    L += ["", f"ISEA DA series vs ours ({ISEA_CONFIG[0]} h, {ISEA_CONFIG[1]} cycles/day per the owner's dashboard selection; "
          "EUR/MW-yr; complete months only). 'x 0.9' applies the 90% wholesale haircut the owner's first note attributed to "
          "RWTH, to confirm in their methodology.", "",
          "| month | ISEA DA | ours | ours x 0.9 | ours / ISEA |", "|---|---|---|---|---|"]
    for m in sorted(isea):
        nxt = (m + timedelta(days=32)).replace(day=1)
        n_days = (nxt - m).days
        got = [v for d, v in ours.items() if m <= d < nxt]
        if len(got) != n_days:
            L.append(f"| {m:%Y-%m} | {isea[m]:,.0f} | not yet ({len(got)} of {n_days} days) | | |")
            continue
        a = sum(got) / n_days * 365
        L.append(f"| {m:%Y-%m} | {isea[m]:,.0f} | {a:,.0f} | {a * 0.9:,.0f} | {a / isea[m]:.2f} |")

L += ["", "## Tier 2c: Chalmers (Mirzaei Alavijeh et al., Applied Energy 2025), SE3 2022, day-ahead only", "",
      "Their battery (owner-supplied, Tables 2-3): 1 MW / 1 MWh; 93% charge and 93% discharge (86.49% round trip); SoC 10-90%; "
      "successive daily MILP. Published DA-only profit before degradation: 40,400 EUR (2022, full year). Ours: `split` "
      "efficiency, SoC 10-90%, start and end of each day at 50% (their rule: to confirm), no cycle cap (24/day), perfect "
      "foresight, no degradation. Our history starts 2022-04-01, so Jan-Mar 2022 is missing until the owner backfills it.", "",
      "| period | days | our profit EUR | their full-year figure |", "|---|---|---|---|"]
chalmers = replace(rep2, spec_id="chalmers-se3", duration_h=1.0, round_trip_efficiency=0.8649, efficiency_applied_on="split",
                   soc_min_frac=0.1, soc_max_frac=0.9, max_cycles_per_day=24.0)
ch = run_spec("SE3", chalmers, date(2022, 1, 1), date(2022, 12, 31))
q1 = {d: v for d, v in ch.items() if d < date(2022, 4, 1)}
L.append(f"| 2022 days present | {len(ch)} of 365 | {sum(ch.values()):,.0f} | 40,400 |")
L.append(f"| of which Jan-Mar | {len(q1)} of 90 | {sum(q1.values()):,.0f} | |")

out = Path("reports/comparisons")
out.mkdir(parents=True, exist_ok=True)
(out / "c7_compare.md").write_text("\n".join(L) + "\n", encoding="utf-8")
print("\n".join(L))
