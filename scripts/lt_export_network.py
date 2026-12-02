"""Export a solved PyPSA network's bus prices and solve facts to plain files (LT-E1 wrapper).

Why: Atlas's main venv has no PyPSA (isolated runtime, ADR-E01). This script runs ONLY in the
pinned PyPSA-Eur environment and writes CSV + JSON that the main venv reads.
Called by: atlas_pipelines.defs.lt_benchmark (subprocess) or by hand.
Usage: <pypsa-env python> -I scripts/lt_export_network.py <solved.nc> <out_dir>
Invariant: values are copied, never filled; a missing or non-finite price is reported, not fixed.
Outputs: prices.csv (snapshot_utc, bus, price), summary.json (hash, sizes, objective, shedding).
"""
import csv
import hashlib
import json
import math
import sys
from pathlib import Path

import pypsa


def main(network_path: str, out_dir: str) -> int:
    path, out = Path(network_path), Path(out_dir)
    out.mkdir(parents=True, exist_ok=False)          # never overwrite an earlier export
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    n = pypsa.Network(str(path))
    ac = n.buses.index[n.buses.carrier == "AC"]
    prices = n.buses_t.marginal_price.reindex(columns=ac)
    with open(out / "prices.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["snapshot_utc", "bus", "price"])
        for t, row in prices.iterrows():
            for bus, value in row.items():
                w.writerow([t.isoformat(), bus, "" if value != value else repr(float(value))])
    # Upstream models load shedding as generators with carrier "load"; any dispatch means
    # demand was not met and prices at those hours are the shedding cost, not a market price.
    shed = n.generators.index[n.generators.carrier == "load"]
    shed_mwh = float(n.generators_t.p.reindex(columns=shed).fillna(0).sum().sum()) if len(shed) else 0.0
    values = prices.to_numpy().ravel()
    summary = {
        "network": str(path), "sha256": digest, "pypsa_version": pypsa.__version__,
        "snapshots": len(n.snapshots), "first_snapshot": str(n.snapshots[0]), "last_snapshot": str(n.snapshots[-1]),
        "ac_buses": [{"bus": b, "country": n.buses.at[b, "country"]} for b in ac],
        "objective": float(n.objective) if getattr(n, "objective", None) is not None else None,
        "price_cells": int(values.size),
        "non_finite_prices": int(sum(1 for v in values if not math.isfinite(v))),
        "load_shedding_generators": len(shed), "load_shed_mwh": shed_mwh,
    }
    (out / "summary.json").write_text(json.dumps(summary, indent=1), encoding="utf-8")
    print(json.dumps({k: v for k, v in summary.items() if k != "ac_buses"}))
    return 0


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:3]))
