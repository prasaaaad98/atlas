"""Read-only lake access for backtests: hash-checked silver loaders and a cached `day_data` (D2).

Why it exists: walk-forward backtests read the same silver days many times (training windows
overlap). This resolves current pointers once (Atlas's when reachable, else the local runner's),
checks every file's bytes against its pointer before reading, caches the frames, and builds each
day's feature frame through the availability gate (forecast/features.py), so backtests and the
Atlas features pipeline use one code path.
Who calls it: the backtest CLI, `make demo-d2`. Never writes to the lake.
"""

from __future__ import annotations

import os
from datetime import date
from pathlib import Path

import polars as pl

from atlas_pipelines.core.hashing import sha256_file
from atlas_pipelines.core.manifest import read_pointer
from atlas_pipelines.forecast import features as F
from atlas_pipelines.forecast.availability import Gate, LeakageError, load_rules


def atlas_index() -> dict | None:
    try:
        from atlas_pipelines.cli import atlas_pointers
        from atlas_pipelines.worker import AtlasClient, urllib_send
        return {(p["asset_key"], p["partition_key"]): p
                for p in atlas_pointers(AtlasClient(urllib_send(os.environ.get("ATLAS_URL", "http://127.0.0.1:8080"))))}
    except Exception:  # noqa: BLE001  (control plane not reachable: local pointers)
        return None


class LakeReader:
    def __init__(self, lake: str, market, zone: str, index: dict | None = None, mode: str = "history",
                 resolve=None):
        """resolve(asset, key) -> pointer dict or None: Atlas tasks pass ctx.resolve_input; otherwise the
        Atlas index (when given) and then the local runner's pointers are used."""
        self.lake, self.market, self.zone, self.mode = lake, market, zone, mode
        self.index = index
        self.resolve = resolve
        self.tampered: list[dict] = []
        self.rules = load_rules()
        self._cache: dict = {}
        self._days: dict = {}
        slug = zone.lower()
        self.assets = {"prices": f"silver.power_prices__{market.id}_{slug}", "demand": f"silver.demand__{market.id}_{slug}",
                       "calendar": f"silver.calendar__{market.id}"}

    def _read(self, asset: str, key: str):
        if (asset, key) in self._cache:
            return self._cache[(asset, key)]
        if self.resolve is not None:
            p = self.resolve(asset, key)
        else:
            p = (self.index or {}).get((asset, key)) or read_pointer(self.lake, asset, key)
        out = None
        if p:
            f = Path(self.lake) / p["uri"]
            if f.is_file() and sha256_file(f) == p["content_hash"]:
                out = (pl.read_parquet(f), p["content_hash"])
            else:
                self.tampered.append({"asset": asset, "partition": key})
        self._cache[(asset, key)] = out
        return out

    def prices(self, d: date):
        return self._read(self.assets["prices"], d.isoformat())

    def demand(self, d: date):
        return self._read(self.assets["demand"], d.isoformat())

    def calendar(self, d: date):
        return self._read(self.assets["calendar"], f"{d.year}-01-01")

    def features(self, d: date, mode: str | None = None):
        """FeatureFrame for delivery day d through the availability gate (mode defaults to the reader's)."""
        gate = Gate(self.rules, self.market, self.zone, d, mode or self.mode)
        return F.build_frame(self.market, self.zone, d, gate, self.prices, self.demand, self.calendar)

    def day_data(self, d: date):
        """(features of d, actual prices of d, input ids) or None. Cached per day."""
        if d in self._days:
            return self._days[d]
        out = None
        actual = self.prices(d)
        if actual is not None:
            gate = Gate(self.rules, self.market, self.zone, d, self.mode)
            try:
                ff = F.build_frame(self.market, self.zone, d, gate, self.prices, self.demand, self.calendar)
            except LeakageError:
                raise                      # a leak is a bug, never skipped
            ids = {r.source_day.isoformat() + ":" + r.input: r.snapshot_id for r in gate.reads if r.snapshot_id}
            ids[d.isoformat() + ":actual"] = actual[1]
            out = (ff.frame, actual[0], ids)
        self._days[d] = out
        return out
