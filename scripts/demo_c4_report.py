"""demo-c4 report: one DE_LU day's forecast vs actual, the two 2h schedules, revenue per band;
then each zone's month: perfect vs realistic revenue and the capture ratio (realistic / perfect).

Reads the demo Atlas's current pointers (ATLAS_URL) for the demo lake (argv[1]); prints; writes
nothing. Capture ratios here are per forecaster; the lower-band rule (owner Q6: the forecaster
with higher revenue over the 90 days before each month) is applied in C5, not here.
Who calls it: scripts/demo-c3.sh c4 (make demo-c4). Data use: ENTSO-E-derived, internal only.
"""

import os
import sys
from datetime import date, timedelta
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "pipelines"))

import polars as pl  # noqa: E402

from atlas_pipelines.cli import atlas_pointers  # noqa: E402
from atlas_pipelines.core.markets import load_registry  # noqa: E402
from atlas_pipelines.worker import AtlasClient, urllib_send  # noqa: E402

lake, d0, d1 = Path(sys.argv[1]), date.fromisoformat(sys.argv[2]), date.fromisoformat(sys.argv[3])
m = load_registry(REPO / "config" / "markets")["entsoe"]
ptrs = {(p["asset_key"], p["partition_key"]): p for p in atlas_pointers(AtlasClient(urllib_send(os.environ["ATLAS_URL"])))}


def table(kind, zone, d):
    p = ptrs.get((f"gold.{kind}__entsoe_{zone.lower()}", d.isoformat()))
    return pl.read_parquet(lake / p["uri"]) if p else None


day = d0 + timedelta(days=7)  # first day with both D-1 and D-7 inside the replayed range
disp = table("sim_dispatch", "DE_LU", day)
two = disp.filter(pl.col("spec_id") == "rep-2h-v1").with_columns(
    pl.col("interval_start_utc").dt.convert_time_zone(m.timezone).dt.hour().alias("hour"),
    ((pl.col("discharge_mw") - pl.col("charge_mw")) * pl.col("interval_minutes") / 60).alias("net_mwh"))
h = two.group_by("foresight", "hour").agg(pl.col("price").mean(), pl.col("settle_price").mean(), pl.col("net_mwh").sum())
piv = {f: {r["hour"]: r for r in h.filter(pl.col("foresight") == f).iter_rows(named=True)} for f in ("perfect", "persistence")}
print(f"DE_LU {day}, 2h battery. Hourly means; net = MWh discharged - charged (+ sells, - buys)")
print(" hour  actual  forecast(persistence)   net perfect   net persistence")
for hr in sorted(piv["perfect"]):
    a, f = piv["perfect"][hr], piv["persistence"].get(hr)
    print(f" {hr:>4} {a['settle_price']:>7.2f} {f['price'] if f else float('nan'):>14.2f} {a['net_mwh']:>17.3f} {f['net_mwh'] if f else float('nan'):>17.3f}")
y = table("sim_daily", "DE_LU", day)
print("\n revenue at actual prices, EUR/MW:")
for r in y.sort("spec_id", "foresight").iter_rows(named=True):
    print(f"  {r['spec_id']:<10} {r['foresight']:<13} {r['revenue']:9.2f}")

print(f"\nmonth {d0}..{d1}, 2h battery: perfect vs realistic (days where that forecaster had its source)")
for z in m.zones:
    rows = [t for d in (d0 + timedelta(n) for n in range((d1 - d0).days + 1)) if (t := table("sim_daily", z, d)) is not None]
    y = pl.concat(rows).filter(pl.col("spec_id") == "rep-2h-v1")
    for f in ("persistence", "weekday_lag7"):
        days = set(y.filter(pl.col("foresight") == f)["local_date"])
        perf = y.filter((pl.col("foresight") == "perfect") & pl.col("local_date").is_in(list(days)))["revenue"].sum()
        real = y.filter(pl.col("foresight") == f)["revenue"].sum()
        print(f"  {z:<6} {f:<13} days {len(days):>2}  perfect {perf:9.2f}  realistic {real:9.2f}  capture {real / perf:6.1%}")
print("(ENTSO-E-derived; internal research only; methodology vbi-0 draft; DA arbitrage only)")
