"""Shared helpers for the simulator tests: real ENTSO-E price days (local-only fixtures) as silver,
and writing one into a test lake with its current pointer, as the price pipeline would."""

import re
from datetime import date
from pathlib import Path

from atlas_pipelines.core.hashing import sha256_file
from atlas_pipelines.core.manifest import set_pointer
from atlas_pipelines.core.markets import load_registry
from atlas_pipelines.sources.entsoe import day_ahead as da
from conftest import FIXTURES, REPO

M = load_registry(REPO / "config" / "markets")["entsoe"]
FX = FIXTURES / "entsoe"
NAME = re.compile(r"^(DE_LU|ES|SE3)_(\d{4}-\d{2}-\d{2})_[a-z_]+$")
OTHER = ("_load_actual", "_load_forecast_da", "_generation_actual", "_wind_solar_forecast_da", "_reserves_daily",
         "_imbalance_prices", "_A01")
PRICE_DAYS = sorted(p for p in FX.glob("*.xml") if NAME.match(p.stem) and not p.stem.endswith(OTHER)) if FX.exists() else []


def silver_of(path):
    zone, day_s = NAME.match(path.stem).groups()
    day = date.fromisoformat(day_s)
    s, _ = da.select_series(da.parse_document(path.read_bytes()), da.series_rule(M, zone))
    return da.build_silver(s, M, zone, day, "fixture"), zone, day


def price_day(zone, day):
    return next(p for p in PRICE_DAYS if p.stem.startswith(f"{zone}_{day}_"))


def put_silver(lake, path):
    silver, zone, day = silver_of(path)
    uri = f"silver/power_prices__entsoe_{zone.lower()}/date={day}/attempt=t/part-0.parquet"
    f = Path(lake) / uri
    f.parent.mkdir(parents=True, exist_ok=True)
    silver.write_parquet(f)
    set_pointer(lake, {"asset_key": f"silver.power_prices__entsoe_{zone.lower()}", "partition_key": str(day), "uri": uri,
                       "content_hash": sha256_file(f), "row_count": silver.height, "schema_version": "power_prices-1",
                       "code_version": "test"})
    return f, zone, day
