"""Slice C2 demo: a month of TB2 (and TB1/TB4 monthly means) for DE_LU, ES and SE3.

Read-only: takes Atlas's current silver price pointers (ATLAS_URL, default :8080), checks each
file's hash against its pointer, computes the spreads in memory with sim/spreads.py and prints
them. Writes nothing; registers nothing (the C2 pipeline goes onto Atlas only once every worker
knows it). A day without complete silver is shown as "-", never filled.
Usage: python scripts/demo_c2.py [YYYY-MM]   (default 2026-10). Who calls it: make demo-c2.
Data use: ENTSO-E-derived, internal research only.
"""

import calendar
import os
import sys
from datetime import date
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "pipelines"))

import polars as pl  # noqa: E402

from atlas_pipelines.cli import atlas_pointers  # noqa: E402
from atlas_pipelines.core.hashing import sha256_file  # noqa: E402
from atlas_pipelines.core.markets import load_registry  # noqa: E402
from atlas_pipelines.sim import spreads  # noqa: E402
from atlas_pipelines.worker import AtlasClient, urllib_send  # noqa: E402

month = sys.argv[1] if len(sys.argv) > 1 else "2026-10"
lake = Path(os.environ.get("LAKE_ROOT", REPO / "lake"))
m = load_registry(REPO / "config" / "markets")["entsoe"]
y, mo = (int(x) for x in month.split("-"))
days = [date(y, mo, d) for d in range(1, calendar.monthrange(y, mo)[1] + 1)]
ptrs = {(p["asset_key"], p["partition_key"]): p
        for p in atlas_pointers(AtlasClient(urllib_send(os.environ.get("ATLAS_URL", "http://127.0.0.1:8080"))))}

table = {z: {} for z in m.zones}
for z in m.zones:
    for d in days:
        p = ptrs.get((f"silver.power_prices__entsoe_{z.lower()}", d.isoformat()))
        f = lake / p["uri"] if p else None
        if not f or not f.is_file() or sha256_file(f) != p["content_hash"]:
            continue
        df, checks = spreads.compute(pl.read_parquet(f), d, len(m.intervals("DAM", d)), m.tz, p["uri"], p["content_hash"])
        if not df.is_empty() and all(c.passed for c in checks):
            table[z][d] = dict(zip(df["product"], df["spread_per_mwh"]))

print(f"TB2 (EUR/MWh) per local day, {month}: mean of the 2 highest minus the 2 lowest local-hour prices")
print("date        " + "".join(f"{z:>10}" for z in m.zones))
for d in days:
    print(d.isoformat() + "  " + "".join(f"{table[z][d]['tb2']:>10.2f}" if d in table[z] else f"{'-':>10}" for z in m.zones))
print("\nmonthly mean over days included:")
for prod in spreads.PRODUCTS:
    vals = {z: [v[prod] for v in table[z].values()] for z in m.zones}
    print(f"  {prod.upper()}  " + "".join(f"{z}: {sum(v)/len(v):7.2f} ({len(v)}/{len(days)} days)   " if v else f"{z}: -   "
                                       for z, v in vals.items()))
print("(ENTSO-E-derived: internal research only; methodology vbi-0 draft)")
