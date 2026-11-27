"""D1: first-seen times of ENTSO-E day-ahead forecasts vs gate closure, and how much they get revised.

Why: ADR-D01. Wind/solar may only become a feature in a zone once its first-seen times are reliably
before gate closure, and backfilled history is only trustworthy if later vintages rarely differ from
the first one. The load and generation schedules fetch tomorrow's forecasts from 09:30 Brussels on
D-1 (config/schedules/entsoe.yaml); every fetch is a vintage with fetched_at. Read-only (Atlas
pointers when reachable, else local), hash-checked. Writes reports/forecast/first_seen.md.
Usage: python scripts/first_seen_report.py LAKE FROM TO
"""

import os
import sys
from datetime import date, timedelta
from pathlib import Path

import polars as pl

from atlas_pipelines.core.config import markets_dir
from atlas_pipelines.core.hashing import sha256_file
from atlas_pipelines.core.manifest import read_pointer
from atlas_pipelines.core.markets import load_registry
from atlas_pipelines.forecast.availability import as_of_for

lake, first, last = sys.argv[1], date.fromisoformat(sys.argv[2]), date.fromisoformat(sys.argv[3])
market = load_registry(markets_dir())["entsoe"]
try:
    from atlas_pipelines.cli import atlas_pointers
    from atlas_pipelines.worker import AtlasClient, urllib_send
    idx = {(p["asset_key"], p["partition_key"]): p
           for p in atlas_pointers(AtlasClient(urllib_send(os.environ.get("ATLAS_URL", "http://127.0.0.1:8080"))))}
except Exception:  # noqa: BLE001
    idx = {}


def read(asset, d):
    p = idx.get((asset, d.isoformat())) or read_pointer(lake, asset, d.isoformat())
    if not p:
        return None
    f = Path(lake) / p["uri"]
    return pl.read_parquet(f) if f.is_file() and sha256_file(f) == p["content_hash"] else None


rows = []
d = first
while d <= last:
    gc = as_of_for(market, d)
    for zone in market.zones:
        slug = zone.lower()
        series = []
        dem = read(f"silver.demand__entsoe_{slug}", d)
        if dem is not None:
            series.append(("load", dem.filter(pl.col("kind") == "forecast").rename({"demand_mw": "mw"})))
        gen = read(f"silver.generation__entsoe_{slug}", d)
        if gen is not None and "fuel_type" in gen.columns:
            fc = gen.filter(pl.col("kind") == "forecast")
            for fuel in sorted(set(fc["fuel_type"].to_list())):
                series.append((fuel, fc.filter(pl.col("fuel_type") == fuel).rename({"generation_mw": "mw"})))
        for name, s in series:
            if s.is_empty():
                continue
            vint = sorted(s["fetched_at_utc"].unique().to_list())
            first_v = s.filter(pl.col("fetched_at_utc") == vint[0]).sort("interval_start_utc")["mw"]
            last_v = s.filter(pl.col("fetched_at_utc") == vint[-1]).sort("interval_start_utc")["mw"]
            diff = (last_v - first_v).abs().max() if len(first_v) == len(last_v) else None
            rows.append({"zone": zone, "day": d, "series": name, "first_seen": vint[0], "gate_closure": gc,
                         "before_gate_closure": vint[0] <= gc, "vintages": len(vint),
                         "max_abs_revision_mw": diff})
    d += timedelta(days=1)

out = Path("reports/forecast")
out.mkdir(parents=True, exist_ok=True)
lines = ["# First-seen times of day-ahead forecasts vs gate closure (ADR-D01)", "",
         "**Internal: not for distribution (ENTSO-E-derived).**", "",
         f"Delivery days {first}..{last}. A series counts as available only when first seen before gate closure "
         "(12:00 local on D-1). Backfilled days are first seen long after delivery and show as 'no'.", "",
         "| zone | series | days | first seen before gate closure | median first seen (local, D-1) | days with later revisions | max revision MW |",
         "|---|---|---|---|---|---|---|"]
if rows:
    df = pl.DataFrame(rows)
    for (zone, series), g in sorted(df.group_by("zone", "series"), key=lambda x: x[0]):
        before = g.filter(pl.col("before_gate_closure"))
        med = (before["first_seen"].sort()[before.height // 2].astimezone(market.tz).strftime("%H:%M")
               if before.height else "-")
        rev = g.filter((pl.col("vintages") > 1) & (pl.col("max_abs_revision_mw") > 0))
        mx = g["max_abs_revision_mw"].max()
        lines.append(f"| {zone} | {series} | {g.height} | {before.height} | {med} | {rev.height} | "
                     f"{'-' if mx is None else f'{mx:,.1f}'} |")
(out / "first_seen.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
print("\n".join(lines))
