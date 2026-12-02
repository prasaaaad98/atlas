"""The serving layer: versioned read-only views over current gold/silver, with the publishing gate (D10; ADR-D08).

Why it exists: every UI (the internal Streamlit dashboard now, a product UI later) reads ONLY these views,
never raw tables, so publishing rights are enforced in one place. Each row carries `publishable`:
  zone rights (registry entsoe.publishing: raw_prices for price views, derived_index for derived views)
  AND every feature source a model used has commercial_use true (config/features/availability.yaml)
  AND the band rule (a model band is never publishable until ADR-D07's rule is met).
US zones have no affirmative publishing rights; the existing gate defaults them to false.
Today every zone is `unknown` and Open-Meteo is non-commercial, so every row is publishable = false:
internal clients see everything, flagged; `public=True` queries refuse any non-publishable row.
Views are built in an in-memory DuckDB attached read-only to the lake catalog (catalog.duckdb, current
pointers only), unioning the per-zone assets that exist. A view whose assets don't exist yet is empty.
Who calls it: serving/api.py, tests.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import duckdb
import polars as pl
import yaml

from atlas_pipelines.core import config
from atlas_pipelines.core.markets import load_registry

SERVING_VERSION = "serving-2"


def market_metadata() -> list[dict]:
    """Supported research zones and units, sourced from the versioned registry."""
    out = []
    for key, market in load_registry(config.REPO_ROOT / "config" / "markets").items():
        if key != "entsoe" and not market.raw.get("gridstatus"):
            continue
        product = market.product("DAM")
        for zone in market.zones:
            out.append(dict(id=key, zone=zone, market=product.canonical_market,
                            currency=market.currency, timezone=market.timezone,
                            native_index=bool(market.raw.get("gridstatus")),
                            forecasts=key in ('entsoe','ercot','pjm'),
                            intervals=[dict(effective_from=str(r.effective_from), minutes=r.minutes)
                                       for r in product.intervals]))
    return out


class NotPublishable(PermissionError):
    """A public query asked for rows the publishing gate does not allow."""


@dataclass(frozen=True)
class ViewDef:
    name: str
    description: str
    table: str                 # the catalog view (<layer>.<dataset>, all zones and markets unioned)
    sql: str                   # select over {t} = one zone table; must expose `zone`
    rights: str                # raw_prices | derived_index | model
    date_column: str


VIEWS = {
    "prices_daily": ViewDef("prices_daily", "Day-ahead price statistics per zone and local day (time-weighted mean, "
                            "min, max, negative-price share)", "silver.power_prices",
                            "SELECT market, zone, local_date, SUM(price * interval_minutes) / SUM(interval_minutes) AS mean_price, "
                            "MIN(price) AS min_price, MAX(price) AS max_price, "
                            "SUM(CASE WHEN price < 0 THEN interval_minutes ELSE 0 END) * 1.0 / SUM(interval_minutes) AS negative_share, "
                            "COUNT(*) AS intervals, ANY_VALUE(currency) AS currency FROM {t} GROUP BY market, zone, local_date",
                            "raw_prices", "local_date"),
    "prices_intervals": ViewDef("prices_intervals", "Day-ahead prices per interval", "silver.power_prices",
                                "SELECT market, zone, local_date, interval_start_utc, interval_minutes, price, currency FROM {t}",
                                "raw_prices", "local_date"),
    "spreads": ViewDef("spreads", "Top-bottom spreads TB1/TB2/TB4 per zone and day (C2)", "gold.spread_index",
                       "SELECT market, zone, currency, local_date, product, spread_per_mwh, top_mean_price, bottom_mean_price, interval_minutes, "
                       "methodology_version FROM {t}", "derived_index", "local_date"),
    "index_monthly": ViewDef("index_monthly", "Virtual-battery index per zone, month, spec and band (C5)", "gold.index_monthly",
                             "SELECT zone, month, spec_id, band, foresight, days_included, days_in_month, complete, revenue_per_mw_eur, "
                             "revenue_per_mw_usd, annualised_per_mw_eur, capture_ratio, methodology_version FROM {t}",
                             "derived_index", "month"),
    "battery_index_monthly": ViewDef("battery_index_monthly", "Native-currency perfect-foresight monthly upper benchmark",
                                     "gold.battery_index_monthly", "SELECT * FROM {t}", "derived_index", "month"),
    "dispatch_day": ViewDef("dispatch_day", "Battery schedules per interval (C3/C4)", "gold.sim_dispatch",
                            "SELECT market, zone, {currency} AS currency, local_date, spec_id, foresight, interval_start_utc, charge_mw, discharge_mw, soc_mwh, "
                            "price, settle_price FROM {t}", "derived_index", "local_date"),
    "forecast_vs_actual": ViewDef("forecast_vs_actual", "Live shadow forecasts per interval with the actual price once known (D8)",
                                  "gold.forecasts",
                                  "SELECT f.zone, f.delivery_date, f.interval_start_utc, f.model_id, f.model_version, f.run_at, f.as_of, "
                                  "f.q05, f.q25, f.q50, f.q75, f.q95, p.price AS actual FROM {t} f LEFT JOIN {prices} p "
                                  "ON p.zone = f.zone AND p.interval_start_utc = f.interval_start_utc", "model", "delivery_date"),
    "shadow_track_record": ViewDef("shadow_track_record", "Shadow forecasts settled at actual prices, misses included (D8)",
                                   "gold.shadow_scores",
                                   "SELECT zone, {currency_zone} AS currency, delivery_date, model_id, model_version, status, spec_id, revenue, perfect_revenue, "
                                   "capture, mae, crps, coverage90 FROM {t}", "model", "delivery_date"),
}


def _publishing() -> tuple[dict, bool]:
    reg = yaml.safe_load((config.REPO_ROOT / "config" / "markets" / "entsoe.yaml").read_text(encoding="utf-8"))
    rights = (reg.get("entsoe") or {}).get("publishing") or {}
    feats = yaml.safe_load((config.REPO_ROOT / "config" / "features" / "availability.yaml").read_text(encoding="utf-8"))
    sources_ok = all(v.get("commercial_use") is True or v.get("commercial_use") == "inherit"
                     for v in feats.get("feature_sources", {}).values())
    return rights, sources_ok


def publishable(rights_kind: str, zone: str) -> bool:
    """The gate for one zone and view kind (also used by exports)."""
    rights, sources_ok = _publishing()
    z = rights.get(zone) or {}
    if rights_kind == "raw_prices":
        return z.get("raw_prices") is True
    if rights_kind == "derived_index":
        return z.get("derived_index") is True
    return False     # model band: internal until ADR-D07's rule is met (and sources_ok, zone rights)


class Serving:
    """Read-only views over a lake catalog. Rebuild with `refresh()` after the catalog changes."""

    def __init__(self, lake_root: str, catalog_path: str | None = None):
        self.catalog = Path(catalog_path or Path(lake_root) / "catalog.duckdb")
        self.con: duckdb.DuckDBPyConnection | None = None
        self.refresh()

    def refresh(self) -> None:
        con = duckdb.connect(":memory:")
        tables: set[str] = set()
        if self.catalog.is_file():
            con.execute(f"ATTACH '{self.catalog.as_posix()}' AS lake (READ_ONLY)")
            tables = {f"{s}.{t}" for s, t in con.execute(
                "SELECT table_schema, table_name FROM information_schema.tables WHERE table_catalog = 'lake'").fetchall()}
        con.execute("CREATE SCHEMA serving")
        metadata = market_metadata()
        zones = "', '".join(m['zone'].replace("'", "''") for m in metadata)
        currency = "CASE " + " ".join(
            "WHEN market = '" + m['market'].replace("'", "''") + "' THEN '" + m['currency'] + "'"
            for m in metadata) + " END"
        self.available = {}
        currency_zone = "CASE " + " ".join(
            "WHEN zone = '" + m['zone'].replace("'", "''") + "' THEN '" + m['currency'] + "'"
            for m in metadata) + " END"
        for v in VIEWS.values():
            if v.table not in tables or ("{prices}" in v.sql and "silver.power_prices" not in tables):
                self.available[v.name] = 0
                continue
            layer, name = v.table.split(".", 1)
            t = f"(SELECT * FROM lake.\"{layer}\".\"{name}\" WHERE zone IN ('{zones}'))"
            prices = f"(SELECT * FROM lake.\"silver\".\"power_prices\" WHERE zone IN ('{zones}'))"
            con.execute(f"CREATE VIEW serving.{v.name} AS {v.sql.format(t=t, prices=prices, currency=currency, currency_zone=currency_zone)}")
            self.available[v.name] = con.execute(f"SELECT COUNT(DISTINCT zone) FROM serving.{v.name}").fetchone()[0]
        self.con = con

    def views(self) -> list[dict]:
        return [{"view": v.name, "description": v.description, "rights": v.rights, "zones": self.available.get(v.name, 0),
                 "version": SERVING_VERSION} for v in VIEWS.values()]

    def query(self, view: str, zone: str | None = None, date_from: str | None = None, date_to: str | None = None,
              limit: int = 100_000, public: bool = False) -> pl.DataFrame:
        if view not in VIEWS:
            raise KeyError(f"unknown view {view!r}")
        v = VIEWS[view]
        if not self.available.get(view):
            return pl.DataFrame()
        where, params = [], []
        if zone:
            where.append("zone = ?")
            params.append(zone)
        if date_from:
            where.append(f"{v.date_column} >= CAST(? AS DATE)")
            params.append(date_from)
        if date_to:
            where.append(f"{v.date_column} <= CAST(? AS DATE)")
            params.append(date_to)
        sql = f"SELECT * FROM serving.{view}" + (" WHERE " + " AND ".join(where) if where else "") + \
              f" ORDER BY zone, {v.date_column} LIMIT {int(limit)}"
        cur = self.con.execute(sql, params)
        cols = [d[0] for d in cur.description]
        data = cur.fetchall()
        df = pl.DataFrame(data, schema=cols, orient="row") if data else pl.DataFrame(schema=cols)
        if df.is_empty():
            return df.with_columns(pl.lit(None, dtype=pl.Boolean).alias("publishable"))
        flags = {z: publishable(v.rights, z) for z in df["zone"].unique().to_list()}
        df = df.with_columns(pl.col("zone").replace_strict(flags, return_dtype=pl.Boolean).alias("publishable"))
        if public and not df["publishable"].all():
            raise NotPublishable(f"{view}: {int((~df['publishable']).sum())} row(s) are not publishable "
                                 f"(zone rights, feature-source rights or the model-band rule)")
        return df
