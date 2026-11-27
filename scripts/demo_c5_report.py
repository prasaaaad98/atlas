"""demo-c5 report: the virtual-battery index for one month, per zone, battery size and band, in EUR
and USD, with days included, completeness and the capture ratio; plus the publishing gate's status.

Reads the demo Atlas's current pointers (ATLAS_URL) for the demo lake (argv[1]); prints; writes
nothing. Who calls it: scripts/demo-c3.sh c5 (make demo-c5). ENTSO-E-derived, internal only.
"""

import os
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "pipelines"))

import polars as pl  # noqa: E402

from atlas_pipelines.cli import atlas_pointers  # noqa: E402
from atlas_pipelines.core.markets import load_registry  # noqa: E402
from atlas_pipelines.sim import publishing  # noqa: E402
from atlas_pipelines.worker import AtlasClient, urllib_send  # noqa: E402

lake, month = Path(sys.argv[1]), sys.argv[2]
m = load_registry(REPO / "config" / "markets")["entsoe"]
ptrs = {(p["asset_key"], p["partition_key"]): p for p in atlas_pointers(AtlasClient(urllib_send(os.environ["ATLAS_URL"])))}
print(f"virtual-battery index, {month[:7]} (methodology vbi-0 draft, DA arbitrage only)")
print(f"{'zone':<6} {'battery':<10} {'band':<6} {'forecaster':<13} {'days':>6} {'complete':>8} {'EUR/MW':>10} "
      f"{'USD/MW':>10} {'EUR/MW-yr':>11} {'capture':>8}")
for z in m.zones:
    p = ptrs.get((f"gold.index_monthly__entsoe_{z.lower()}", month))
    if not p:
        print(f"{z:<6} no index for {month}")
        continue
    for r in pl.read_parquet(lake / p["uri"]).sort("spec_id", "band", descending=[False, True]).iter_rows(named=True):
        cap = f"{r['capture_ratio']:.1%}" if r["capture_ratio"] is not None else "-"
        print(f"{z:<6} {r['spec_id']:<10} {r['band']:<6} {r['foresight']:<13} {r['days_included']:>3}/{r['days_in_month']:<2} "
              f"{str(r['complete']):>8} {r['revenue_per_mw_eur']:>10.2f} {r['revenue_per_mw_usd']:>10.2f} "
              f"{r['annualised_per_mw_eur']:>11.0f} {cap:>8}")
print("\npublishing gate (derived_index): " + ", ".join(f"{z}={s['derived_index']}" for z, s in publishing.statuses(m).items())
      + " -> public output refused for every zone; internal only")
