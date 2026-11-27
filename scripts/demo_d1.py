"""make demo-d1: one real day's point-in-time feature frame, with each input's availability time.

Read-only. Reads current silver through Atlas's pointers (ATLAS_URL, default :8080) when reachable,
else the local runner's pointers; every file is hash-checked. Builds the frame for ZONE and DAY,
prints every input read (known_at vs as_of), the missing inputs, a few rows, and then shows the
leakage guard refusing D's own prices. Internal research only (ENTSO-E).
Usage: python scripts/demo_d1.py LAKE ZONE DAY
"""

import os
import sys
from datetime import date
from pathlib import Path

import polars as pl

from atlas_pipelines.core.config import markets_dir
from atlas_pipelines.core.hashing import sha256_file
from atlas_pipelines.core.manifest import read_pointer
from atlas_pipelines.core.markets import load_registry
from atlas_pipelines.forecast import features as F
from atlas_pipelines.forecast.availability import Gate, LeakageError, load_rules

lake, zone, day = sys.argv[1], sys.argv[2], date.fromisoformat(sys.argv[3])
market = load_registry(markets_dir())["entsoe"]
slug = zone.lower()
try:
    from atlas_pipelines.cli import atlas_pointers
    from atlas_pipelines.worker import AtlasClient, urllib_send
    idx = {(p["asset_key"], p["partition_key"]): p
           for p in atlas_pointers(AtlasClient(urllib_send(os.environ.get("ATLAS_URL", "http://127.0.0.1:8080"))))}
    where = "Atlas current pointers"
except Exception:  # noqa: BLE001  (no control plane: fall back to local pointers)
    idx, where = None, "local runner pointers"


def pointer(asset, key):
    hit = idx.get((asset, key)) if idx is not None else None
    return hit or read_pointer(lake, asset, key)


def loader(asset, key_of=lambda d: d.isoformat()):
    def load(d):
        p = pointer(asset, key_of(d))
        if not p:
            return None
        f = Path(lake) / p["uri"]
        if not f.is_file() or sha256_file(f) != p["content_hash"]:
            return None
        return pl.read_parquet(f), p["content_hash"]
    return load


gate = Gate(load_rules(), market, zone, day, "history")
ff = F.build_frame(market, zone, day, gate, loader(f"silver.power_prices__entsoe_{slug}"),
                   loader(f"silver.demand__entsoe_{slug}"), loader("silver.calendar__entsoe", lambda d: f"{d.year}-01-01"))
print(f"features {F.FEATURE_SET} for {zone} {day}; as_of {gate.as_of.isoformat()} ({where}); internal research only")
print(f"{'input':22s} {'source day':11s} {'known at':26s} {'status':8s} snapshot")
for r in ff.provenance():
    print(f"{r['input']:22s} {r['source_day']:11s} {r['known_at'][:25]:26s} {r['status']:8s} {(r['snapshot_id'] or '')[:19]}")
print(f"missing inputs: {ff.missing or 'none'}")
f = ff.frame
print(f"rows {f.height}; columns {len(f.columns)}")
for row in f.select("interval_of_day", "local_hour", "local_minute", "price_d1", "price_d7", "d1_mean", "load_fc_mw",
                    "is_public_holiday").head(6).iter_rows():
    print("  ", row)
try:
    gate.check("da_prices_own_zone", day, "the-target")
except LeakageError as e:
    print(f"leakage guard: reading {day}'s own prices -> LeakageError: {e}")
