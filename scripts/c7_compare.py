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
SUMMER = {4, 5, 6, 7, 8, 9}   # ASSUMED (AleaSoft's season definition not in the owner's note): Apr-Sep vs Oct-Mar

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
L += ["", "## Tier 1b: 2023-2025 pooled: share of accumulated TB1 from the top 10% of days; summer/winter mean TB1", "",
      f"Season split ASSUMED: summer = months {sorted(SUMMER)}, winter = the rest (AleaSoft's definition to confirm).", "",
      "| zone | days (of 1096) | top-10% share | owner-supplied | summer/winter | owner-supplied |", "|---|---|---|---|---|---|"]
ref_top = {"ES": "18%", "DE_LU": "23%", "SE3": "29%"}
ref_sw = {"SE3": "0.60", "ES": "1.12", "DE_LU": "1.59"}
for zone in market.zones:
    z = pool.filter(pl.col("zone") == zone)
    if z.is_empty():
        L.append(f"| {zone} | 0 | - | {ref_top[zone]} | - | {ref_sw[zone]} |")
        continue
    v = np.sort(z["tb1_h"].to_numpy())[::-1]
    k = max(1, int(round(0.1 * len(v))))
    sw = z.filter(pl.col("month").is_in(list(SUMMER)))["tb1_h"].mean() / z.filter(~pl.col("month").is_in(list(SUMMER)))["tb1_h"].mean()
    L.append(f"| {zone} | {z.height} | {v[:k].sum() / v.sum():.0%} | {ref_top[zone]} | {sw:.2f} | {ref_sw[zone]} |")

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

L += ["", "## Tier 1c: the 15-minute switch: 2 h perfect-foresight revenue on 15-min prices vs the same days averaged to hours", "",
      "Owner-supplied reference: Rystad, day-ahead arbitrage potential +14% on average after the switch (their metric's definition to confirm).", "",
      "| zone | days from 2025-10-01 | revenue on 15-min | on hourly averages | uplift |", "|---|---|---|---|---|"]
spec2 = next(s for s in representative_specs() if s.spec_id == "rep-2h-v1")
for zone in market.zones:
    q = h = 0.0
    n = 0
    d = SWITCH
    while d <= date(2026, 11, 28):
        df = load(zone, d)
        d += timedelta(days=1)
        if df is None or not (df["interval_minutes"] == 15).all():
            continue
        df = df.sort("interval_start_utc")
        pr = df["price"].to_numpy()
        a = solve_day(list(pr), [15] * len(pr), spec2)
        q += float(np.sum(pr * (a.discharge_mw - a.charge_mw) * a.dt_h))
        hp = hourly(df)
        b = solve_day(list(hp), [60] * len(hp), spec2)
        h += float(np.sum(hp * (b.discharge_mw - b.charge_mw) * b.dt_h))
        n += 1
    L.append(f"| {zone} | {n} | {q:,.0f} | {h:,.0f} | {(q / h - 1 if h else float('nan')):+.1%} |")

out = Path("reports/comparisons")
out.mkdir(parents=True, exist_ok=True)
(out / "c7_compare.md").write_text("\n".join(L) + "\n", encoding="utf-8")
print("\n".join(L))
