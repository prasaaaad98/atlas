"""demo-c3 report: DE_LU daily 2h revenue, month totals per spec and zone, and integrity checks.

Reads the demo Atlas's current pointers (ATLAS_URL) for the demo lake given as argv[1]; checks
every current file's hash against its pointer; recomputes each day in-process from the same silver
bytes and requires the gold rows to be identical. Prints; writes nothing.
Who calls it: scripts/demo-c3.sh. Data use: ENTSO-E-derived, internal research only.
"""

import os
import sys
from datetime import date, timedelta
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "pipelines"))

import polars as pl  # noqa: E402

from atlas_pipelines.cli import atlas_pointers  # noqa: E402
from atlas_pipelines.core.hashing import sha256_file  # noqa: E402
from atlas_pipelines.core.markets import load_registry  # noqa: E402
from atlas_pipelines.defs.sim_entsoe import representative_specs  # noqa: E402
from atlas_pipelines.sim import run  # noqa: E402
from atlas_pipelines.worker import AtlasClient, urllib_send  # noqa: E402

lake, d0, d1 = Path(sys.argv[1]), date.fromisoformat(sys.argv[2]), date.fromisoformat(sys.argv[3])
m = load_registry(REPO / "config" / "markets")["entsoe"]
ptrs = {(p["asset_key"], p["partition_key"]): p for p in atlas_pointers(AtlasClient(urllib_send(os.environ["ATLAS_URL"])))}
bad = [k for k, p in ptrs.items() if not (lake / p["uri"]).is_file() or sha256_file(lake / p["uri"]) != p["content_hash"]]
print(f"current pointers: {len(ptrs)}; files missing or not matching their hash: {len(bad)}")

days = [d0 + timedelta(n) for n in range((d1 - d0).days + 1)]
specs = representative_specs()
mismatch, rows = 0, []
for z in m.zones:
    for d in days:
        g = ptrs.get((f"gold.sim_daily__entsoe_{z.lower()}", d.isoformat()))
        s = ptrs.get((f"silver.power_prices__entsoe_{z.lower()}", d.isoformat()))
        if not g or not s:
            continue
        daily = pl.read_parquet(lake / g["uri"]).filter(pl.col("foresight") == "perfect")
        silver = pl.read_parquet(lake / s["uri"])
        _, again, _ = run.run_day(silver, silver, specs, "perfect", d, len(m.intervals("DAM", d)), [s["content_hash"]])
        mismatch += not daily.drop("input_snapshot_ids").equals(again.drop("input_snapshot_ids"))
        rows.append(daily)
y = pl.concat(rows)
print(f"zone-days with gold: {y.select('zone', 'local_date').unique().height} of {len(days) * len(m.zones)}; "
      f"gold differing from an in-process recompute of the same silver: {mismatch}")

de = y.filter((pl.col("zone") == "DE_LU") & (pl.col("spec_id") == "rep-2h-v1")).sort("local_date")
print("\nDE_LU, 2h battery, perfect foresight (EUR per MW per day):")
for r in de.iter_rows(named=True):
    print(f"  {r['local_date']}  revenue {r['revenue']:8.2f}  cycles {r['cycles']:.2f}  MILP {'yes' if r['used_milp'] else 'no'}")
print("\nmonth totals, EUR/MW (annualised = sum / days x 365):")
for (z, spec), g in sorted(y.group_by("zone", "spec_id"), key=lambda t: t[0]):
    n = g.height
    print(f"  {z:<6} {spec:<10} sum {g['revenue'].sum():9.2f}  days {n:>2}  annualised {g['revenue'].sum() / n * 365:10.0f}  "
          f"MILP days {int(g['used_milp'].sum())}")
print("(ENTSO-E-derived; internal research only; methodology vbi-0 draft; DA arbitrage only)")
