"""Canonical silver schemas (PHASE_AB_PLAN.md §3.3, ADR-B02) and the schema check.

Why it exists: every market adapter writes the same columns with the same
types, so shared checks, gold builders and the simulator never special-case a
market. The schema check is blocking: a missing column, wrong type or an
unexpected null stops the pointer from moving.
Who calls it: adapters' silver tasks, before writing Parquet.

ADR-B02 decisions reflected here (proposed, 2026-11-25):
  - `zone` (not `location`) everywhere, matching the registry's `zones`.
  - Lineage column `source_uri`: the bronze file's lake URI. It is immutable
    and identical under every runner, unlike database materialization ids.
  - All timestamps are UTC (`Datetime("us", "UTC")`).
"""

from __future__ import annotations

import polars as pl

from atlas_pipelines.core.task import CheckResult

UTC = pl.Datetime("us", "UTC")

# column -> (dtype, nullable)
POWER_PRICES: dict[str, tuple[pl.DataType, bool]] = {
    "market": (pl.String, False),
    "zone": (pl.String, False),
    "interval_start_utc": (UTC, False),
    "interval_end_utc": (UTC, False),
    "interval_minutes": (pl.Int16, False),
    "local_date": (pl.Date, False),
    "local_block": (pl.Int16, False),
    "price": (pl.Float64, False),  # per MWh, local currency
    "currency": (pl.String, False),
    "source_uri": (pl.String, False),
}

WEATHER_HOURLY: dict[str, tuple[pl.DataType, bool]] = {
    "location_id": (pl.String, False),  # "<market>:<zone>", e.g. "entsoe:DE_LU"
    "ts_utc": (UTC, False),  # source timestamp; see per-variable semantics below
    "temperature_c": (pl.Float64, True),  # instant at ts_utc
    "ghi_w_m2": (pl.Float64, True),  # mean over [ts_utc - 1 h, ts_utc) (Open-Meteo "preceding hour mean")
    "cloud_cover_pct": (pl.Float64, True),  # instant
    "wind_speed_100m_m_s": (pl.Float64, True),  # instant
    "is_forecast": (pl.Boolean, False),
    "issued_at_utc": (UTC, True),  # null for archive/reanalysis rows (§3.4a)
    "source_uri": (pl.String, False),
}


# gold.daily_spreads (gold/spreads.py; definitions owner-confirmed 2026-11-25).
DAILY_SPREADS: dict[str, tuple[pl.DataType, bool]] = {
    "market": (pl.String, False),
    "zone": (pl.String, False),
    "local_date": (pl.Date, False),
    "interval_minutes": (pl.Int16, False),
    "intervals": (pl.Int16, False),
    "currency": (pl.String, False),
    "min_price": (pl.Float64, False),
    "max_price": (pl.Float64, False),
    "max_min_spread": (pl.Float64, False),
    "block_minutes": (pl.Int16, False),
    "best_2h_buy_start_utc": (UTC, True),   # null only if two blocks don't fit in the day
    "best_2h_buy_mean": (pl.Float64, True),
    "best_2h_sell_start_utc": (UTC, True),
    "best_2h_sell_mean": (pl.Float64, True),
    "best_2h_spread": (pl.Float64, True),
    "source_uri": (pl.String, False),          # the silver file the row was computed from
    "source_content_hash": (pl.String, False),
    "definition_version": (pl.String, False),
}


# silver.calendar (B4e; PHASE_AB_PLAN.md §3.3). Key (market, zone, local_date).
# special_day_source and provenance are lineage additions to the plan's columns.
CALENDAR: dict[str, tuple[pl.DataType, bool]] = {
    "market": (pl.String, False),
    "zone": (pl.String, False),
    "local_date": (pl.Date, False),
    "is_weekend": (pl.Boolean, False),
    "is_public_holiday": (pl.Boolean, False),
    "holiday_name": (pl.String, True),
    "is_special_day": (pl.Boolean, False),
    "special_day_name": (pl.String, True),
    "special_day_announced_on": (pl.Date, True),   # point-in-time (§3.4a): not usable before this date
    "special_day_source": (pl.String, True),       # the owner's citation
    "dst_transition": (pl.String, False),          # none | short | long, from the zone's local time zone
    "provenance": (pl.String, False),              # holidays version + special-day file hash
}


# silver.demand (PHASE_AB_PLAN.md §3.3, EIA plan §4). Actuals and forecast vintages.
# Additions to the plan: local_date/local_hour (derived from the zone's local time
# zone), fetched_at_utc + availability_assumption (EIA doesn't publish forecast issue
# times: issued_at_utc stays null, ADR-B06 addendum), source_uri lineage (ADR-B02).
DEMAND: dict[str, tuple[pl.DataType, bool]] = {
    "market": (pl.String, False),
    "zone": (pl.String, False),
    "interval_start_utc": (UTC, False),
    "interval_end_utc": (UTC, False),
    "interval_minutes": (pl.Int16, False),
    "local_date": (pl.Date, False),
    "local_hour": (pl.Int8, False),
    "demand_mw": (pl.Float64, True),          # average MW over the interval; null = source gap
    "kind": (pl.String, False),               # actual | forecast
    "issued_at_utc": (UTC, True),             # null when the source publishes no issue time (EIA-930)
    "horizon_minutes": (pl.Int32, True),      # interval_start − issued_at; null when issued_at is null
    "fetched_at_utc": (UTC, False),           # when we fetched it: the earliest a forecast is known to us
    "availability_assumption": (pl.String, True),  # registry rule for history, status assumed (EIA plan §4)
    "source_uri": (pl.String, False),
}

# silver.generation (PHASE_AB_PLAN.md §3.3, ADR-B09): demand's columns with fuel_type and
# generation_mw. fuel_type is canonical (config/mappings/fuel_types.yaml); source_type keeps
# the source's own code (B16, SUN) so mapping never loses detail. direction: generation |
# consumption (storage charging, a separate source series; value positive) | net (one signed
# series, EIA-930). Key: (kind, interval_start_utc, source_type, direction, fetched_at_utc).
GENERATION: dict[str, tuple[pl.DataType, bool]] = {
    "market": (pl.String, False),
    "zone": (pl.String, False),
    "interval_start_utc": (UTC, False),
    "interval_end_utc": (UTC, False),
    "interval_minutes": (pl.Int16, False),
    "local_date": (pl.Date, False),
    "local_hour": (pl.Int8, False),
    "fuel_type": (pl.String, False),
    "source_type": (pl.String, False),
    "direction": (pl.String, False),          # generation | consumption | net
    "generation_mw": (pl.Float64, True),      # average MW as sent; `net` rows may be negative (station use, charging)
    "series_complete": (pl.Boolean, False),   # this series (kind, source_type, direction, fetch) covers the whole day (ADR-B10)
    "kind": (pl.String, False),               # actual | forecast (EIA-930 has no fuel forecasts)
    "issued_at_utc": (UTC, True),
    "horizon_minutes": (pl.Int32, True),
    "fetched_at_utc": (UTC, False),
    "availability_assumption": (pl.String, True),
    "source_uri": (pl.String, False),
}

# silver.fuel_carbon_prices (PHASE_AB_PLAN.md §3.3). Key (commodity, hub, trade_date,
# delivery_period). Vocabulary in config/commodities/*.yaml. Additions: source_series,
# fetched_at_utc (point-in-time, §3.4a), source_uri lineage (ADR-B02).
FUEL_CARBON_PRICES: dict[str, tuple[pl.DataType, bool]] = {
    "commodity": (pl.String, False),
    "hub": (pl.String, False),
    "trade_date": (pl.Date, False),
    "delivery_period": (pl.String, False),
    "price": (pl.Float64, False),
    "currency": (pl.String, False),
    "unit": (pl.String, False),
    "source_series": (pl.String, False),
    "fetched_at_utc": (UTC, False),
    "source_uri": (pl.String, False),
}

# silver.storage_capacity (EIA plan §4): one row per storage generator per report month,
# as EIA's generator inventory lists it. zone = balancing authority (null when EIA gives
# none). energy_mwh and expected_online_month: the API route has neither (always null
# until a source that has them is added). Key (report_month, plant_id, generator_id).
STORAGE_CAPACITY: dict[str, tuple[pl.DataType, bool]] = {
    "market": (pl.String, False),
    "zone": (pl.String, True),
    "state": (pl.String, True),
    "report_month": (pl.Date, False),
    "plant_id": (pl.String, False),
    "generator_id": (pl.String, False),
    "plant_name": (pl.String, True),
    "entity_name": (pl.String, True),
    "storage_type": (pl.String, False),
    "status": (pl.String, False),
    "source_status": (pl.String, False),
    "source_prime_mover": (pl.String, False),
    "capacity_mw": (pl.Float64, True),
    "net_summer_mw": (pl.Float64, True),
    "net_winter_mw": (pl.Float64, True),
    "energy_mwh": (pl.Float64, True),
    "operating_month": (pl.Date, True),
    "planned_retirement_month": (pl.Date, True),
    "expected_online_month": (pl.Date, True),
    "fetched_at_utc": (UTC, False),
    "source_uri": (pl.String, False),
}

# silver.interchange (EIA plan §4): net interchange per zone and interval.
INTERCHANGE: dict[str, tuple[pl.DataType, bool]] = {
    "market": (pl.String, False),
    "zone": (pl.String, False),
    "interval_start_utc": (UTC, False),
    "interval_end_utc": (UTC, False),
    "interval_minutes": (pl.Int16, False),
    "local_date": (pl.Date, False),
    "local_hour": (pl.Int8, False),
    "net_interchange_mw": (pl.Float64, True),  # positive = net exports (registry: interchange_sign)
    "fetched_at_utc": (UTC, False),
    "source_uri": (pl.String, False),
}


# gold.fundamentals_hourly (EIA plan E7): per BA and UTC hour, from silver demand,
# generation and interchange only. Definitions: docs/data/gold.md (proposed, owner to
# confirm) and config/gold/fundamentals.yaml. Null = not computable from what the
# source reported (never filled).
FUNDAMENTALS_HOURLY: dict[str, tuple[pl.DataType, bool]] = {
    "market": (pl.String, False),
    "zone": (pl.String, False),
    "interval_start_utc": (UTC, False),
    "interval_end_utc": (UTC, False),
    "local_date": (pl.Date, False),
    "local_hour": (pl.Int8, False),
    "demand_mw": (pl.Float64, False),
    "solar_mw": (pl.Float64, True),            # null: the BA reported no solar that day
    "wind_mw": (pl.Float64, True),
    "net_load_mw": (pl.Float64, True),         # demand − solar − wind; null if either is null
    "generation_mw": (pl.Float64, False),      # total NET generation, every reported fuel
    "renewable_mw": (pl.Float64, False),       # reported fuels in the configured renewable set
    "renewable_share": (pl.Float64, True),     # renewable_mw / generation_mw; null if generation_mw <= 0
    "net_interchange_mw": (pl.Float64, True),  # positive = net exports; null = source gap
    "demand_source_hash": (pl.String, False),  # sha256 of each silver input file (lineage)
    "generation_source_hash": (pl.String, False),
    "interchange_source_hash": (pl.String, True),  # null when no current interchange partition
}

# gold.storage_buildout (EIA plan E7): per BA (zone null = EIA gave none) and report month.
STORAGE_BUILDOUT: dict[str, tuple[pl.DataType, bool]] = {
    "market": (pl.String, False),
    "zone": (pl.String, True),
    "report_month": (pl.Date, False),
    "operating_mw": (pl.Float64, False),       # nameplate, status operating
    "operating_generators": (pl.Int32, False),
    "added_mw": (pl.Float64, False),           # operating, with operating_month = report_month
    "standby_mw": (pl.Float64, False),
    "out_of_service_mw": (pl.Float64, False),  # both out-of-service statuses
    "source_hash": (pl.String, False),
}


def empty_frame(schema: dict) -> pl.DataFrame:
    return pl.DataFrame(schema={c: t for c, (t, _) in schema.items()})


def schema_check(df: pl.DataFrame, schema: dict, name: str) -> CheckResult:
    problems = []
    missing = [c for c in schema if c not in df.columns]
    extra = [c for c in df.columns if c not in schema]
    if missing:
        problems.append(f"missing columns {missing}")
    if extra:
        problems.append(f"unexpected columns {extra}")
    for col, (dtype, nullable) in schema.items():
        if col not in df.columns:
            continue
        if df.schema[col] != dtype:
            problems.append(f"{col}: {df.schema[col]} != {dtype}")
        if not nullable and df[col].null_count():
            problems.append(f"{col}: {df[col].null_count()} nulls")
    return CheckResult(f"schema_{name}", "blocking", not problems, {"problems": problems, "rows": df.height})

# gold.net_load (B4 gold, ADR-B10): per zone, kind (actual | forecast) and interval of the local
# day. Inputs are declared (config/gold/net_load.yaml): demand + every wind/solar series. An
# interval where any declared input has no value has net_load_mw null and names what is missing;
# nothing is filled. Actual: latest vintage. Forecast: latest vintage known by decision_at_utc
# (the start of the local day; owner 2026-11-27), checked by no_lookahead.
NET_LOAD: dict[str, tuple[pl.DataType, bool]] = {
    "market": (pl.String, False),
    "zone": (pl.String, False),
    "kind": (pl.String, False),
    "interval_start_utc": (UTC, False),
    "interval_end_utc": (UTC, False),
    "interval_minutes": (pl.Int16, False),
    "local_date": (pl.Date, False),
    "local_hour": (pl.Int8, False),
    "demand_mw": (pl.Float64, True),
    "solar_mw": (pl.Float64, True),           # null if any solar series lacks this interval
    "wind_mw": (pl.Float64, True),            # onshore + offshore; null if any wind series lacks it
    "net_load_mw": (pl.Float64, True),        # demand − solar − wind; null exactly where an input is missing
    "missing_inputs": (pl.String, True),      # comma-separated, e.g. "B18" or "wind_offshore (absent)"; null = none
    "decision_at_utc": (UTC, True),           # forecast rows: inputs known by then (local day start); actual: null
    "demand_fetched_at_utc": (UTC, True),     # vintage used
    "generation_fetched_at_utc": (UTC, True),
    "demand_source_hash": (pl.String, False),
    "generation_source_hash": (pl.String, False),
}

# gold.generation_mix (ADR-B09): generation per gold fuel_group (config/mappings/fuel_types.yaml)
# so cross-market comparisons don't depend on each market's detail. Direction kept (storage
# charging is its own row). Null where any series of the group lacks the interval.
GENERATION_MIX: dict[str, tuple[pl.DataType, bool]] = {
    "market": (pl.String, False),
    "zone": (pl.String, False),
    "kind": (pl.String, False),
    "interval_start_utc": (UTC, False),
    "interval_end_utc": (UTC, False),
    "interval_minutes": (pl.Int16, False),
    "local_date": (pl.Date, False),
    "fuel_group": (pl.String, False),
    "direction": (pl.String, False),
    "generation_mw": (pl.Float64, True),
    "series": (pl.Int16, False),              # series in this group and direction that day
    "missing_series": (pl.String, True),
    "generation_source_hash": (pl.String, False),
}

# gold.block_profiles (B7, owner-confirmed 2026-11-27): one row per local clock hour that occurs
# on the delivery day (23/24/25); the fall-back repeated hour has hour_occurrence 2.
BLOCK_PROFILES: dict[str, tuple[pl.DataType, bool]] = {
    "market": (pl.String, False),
    "zone": (pl.String, False),
    "local_date": (pl.Date, False),
    "local_hour": (pl.Int8, False),
    "hour_occurrence": (pl.Int8, False),      # 2 only for the repeated hour on a fall-back day
    "hour_start_utc": (UTC, False),
    "hour_end_utc": (UTC, False),
    "interval_minutes": (pl.Int16, False),
    "intervals": (pl.Int16, False),
    "mean_price": (pl.Float64, False),        # mean of the interval prices inside the hour
    "min_price": (pl.Float64, False),
    "max_price": (pl.Float64, False),
    "currency": (pl.String, False),
    "source_uri": (pl.String, False),
    "source_content_hash": (pl.String, False),
    "definition_version": (pl.String, False),
}

# gold.spread_index (PHASE_C_PLAN.md §3, C2): top-bottom spreads per zone and local day.
# TBn = mean of the n highest hourly means − mean of the n lowest (hours = local clock hours, as in
# gold.block_profiles). Key (local_date, product). source_hash = the exact silver bytes used.
SPREAD_INDEX: dict[str, tuple[pl.DataType, bool]] = {
    "market": (pl.String, False),
    "zone": (pl.String, False),
    "local_date": (pl.Date, False),
    "product": (pl.String, False),            # tb1 | tb2 | tb4
    "hours_used": (pl.Int8, False),           # n
    "hours_in_day": (pl.Int8, False),         # 23 / 24 / 25
    "top_mean_price": (pl.Float64, False),
    "bottom_mean_price": (pl.Float64, False),
    "spread_per_mwh": (pl.Float64, False),    # top − bottom, currency per MWh
    "currency": (pl.String, False),
    "interval_minutes": (pl.Int16, False),    # resolution of the silver prices averaged (60 / 15)
    "methodology_version": (pl.String, False),
    "source_uri": (pl.String, False),
    "source_hash": (pl.String, False),
}

# gold.sim_dispatch / gold.sim_daily (PHASE_C_PLAN.md §3, C3): the battery schedule per interval
# and its settled result per day, per spec and foresight mode. Values rounded before writing (MW and
# MWh to 1e-6, money to 1e-4) so the same inputs give the same bytes. Solve time is NOT stored here
# (it varies run to run); it goes into the attempt's check metrics instead.
SIM_DISPATCH: dict[str, tuple[pl.DataType, bool]] = {
    "market": (pl.String, False),
    "zone": (pl.String, False),
    "local_date": (pl.Date, False),
    "spec_id": (pl.String, False),
    "foresight": (pl.String, False),          # perfect | persistence | weekday_lag7 | model:<id>
    "interval_start_utc": (UTC, False),
    "interval_minutes": (pl.Int16, False),
    "charge_mw": (pl.Float64, False),
    "discharge_mw": (pl.Float64, False),
    "soc_mwh": (pl.Float64, False),           # after the interval
    "price": (pl.Float64, False),             # the price the schedule was decided on
    "settle_price": (pl.Float64, False),      # the price it was paid at
    "methodology_version": (pl.String, False),
}

# price_source / scenario_id / price_basis (PHASE_C_PLAN.md §4.6): what prices the result was paid at.
# Phase C writes only actual / null / nominal; Phase E scenario runs reuse the same code and table
# shape in SEPARATE assets, and the index refuses any row that is not actual.
SIM_DAILY: dict[str, tuple[pl.DataType, bool]] = {
    "market": (pl.String, False),
    "zone": (pl.String, False),
    "local_date": (pl.Date, False),
    "spec_id": (pl.String, False),
    "foresight": (pl.String, False),
    "price_source": (pl.String, False),       # actual | forecast | scenario
    "scenario_id": (pl.String, True),         # null unless price_source = scenario
    "price_basis": (pl.String, False),        # nominal | real-YYYY
    "revenue": (pl.Float64, False),           # settled: Σ settle_price·(discharge − charge)·Δt
    "charge_cost": (pl.Float64, False),
    "discharge_revenue": (pl.Float64, False),
    "energy_charged_mwh": (pl.Float64, False),
    "energy_discharged_mwh": (pl.Float64, False),
    "cycles": (pl.Float64, False),
    "upper_bound": (pl.Float64, False),       # analytic bound on the decision prices (sorting)
    "hours_in_day": (pl.Float64, False),
    "currency": (pl.String, False),
    "solver_status": (pl.String, False),
    "used_milp": (pl.Boolean, False),
    "solver_version": (pl.String, False),
    "methodology_version": (pl.String, False),
    "input_snapshot_ids": (pl.String, False),  # content hashes of every input (decision + settlement)
}

# silver.fx_rates (PHASE_C_PLAN.md §3, C5): ECB euro reference rates exactly as published, one row
# per published day (no weekend or TARGET-holiday rows: silver is never filled). rate = quote per
# base (USD per 1 EUR). Key (rate_date, base, quote).
FX_RATES: dict[str, tuple[pl.DataType, bool]] = {
    "rate_date": (pl.Date, False),
    "base": (pl.String, False),
    "quote": (pl.String, False),
    "rate": (pl.Float64, False),
    "obs_status": (pl.String, True),
    "source_series": (pl.String, False),
    "fetched_at_utc": (UTC, False),
    "source_uri": (pl.String, False),
}

# gold.index_daily / gold.index_monthly (PHASE_C_PLAN.md §3-4.4, C5): the virtual-battery index per
# zone, spec (duration) and band. Partition (zone, month). Missing days are rows with complete =
# false and null values, never filled. USD uses the ECB rate of the day or the latest earlier one
# (fx_rate_date says which).
INDEX_DAILY: dict[str, tuple[pl.DataType, bool]] = {
    "market": (pl.String, False),
    "zone": (pl.String, False),
    "local_date": (pl.Date, False),
    "spec_id": (pl.String, False),
    "band": (pl.String, False),               # upper | lower (later: model)
    "foresight": (pl.String, False),          # perfect | the lower band's forecaster that month
    "complete": (pl.Boolean, False),
    "revenue_per_mw_eur": (pl.Float64, True),
    "revenue_per_mw_usd": (pl.Float64, True),
    "fx_rate_usd_per_eur": (pl.Float64, True),
    "fx_rate_date": (pl.Date, True),
    "methodology_version": (pl.String, False),
}

INDEX_MONTHLY: dict[str, tuple[pl.DataType, bool]] = {
    "market": (pl.String, False),
    "zone": (pl.String, False),
    "month": (pl.Date, False),                # first day of the month
    "spec_id": (pl.String, False),
    "band": (pl.String, False),
    "foresight": (pl.String, False),
    "days_included": (pl.Int16, False),
    "days_in_month": (pl.Int16, False),
    "complete": (pl.Boolean, False),          # every day included (owner Q9)
    "revenue_per_mw_eur": (pl.Float64, False),
    "revenue_per_mw_usd": (pl.Float64, False),
    "annualised_per_mw_eur": (pl.Float64, True),   # sum ÷ days included × 365
    "annualised_per_mw_usd": (pl.Float64, True),
    "capture_ratio": (pl.Float64, True),      # lower ÷ upper over the lower band's days (same on both rows)
    "methodology_version": (pl.String, False),
}

# gold.features (PHASE_D_PLAN.md §10, D1): one point-in-time feature row per interval of the delivery
# day, built only from values available at as_of (gate closure on D-1; forecast/availability.py).
# Missing inputs are null, never filled. snapshot_ids: content hashes of every input read.
FEATURES: dict[str, tuple[pl.DataType, bool]] = {
    "market": (pl.String, False),
    "zone": (pl.String, False),
    "delivery_date": (pl.Date, False),
    "interval_start_utc": (UTC, False),
    "interval_minutes": (pl.Int16, False),
    "interval_of_day": (pl.Int16, False),
    "local_hour": (pl.Int8, False),
    "local_minute": (pl.Int8, False),
    "weekday": (pl.Int8, False),
    "month": (pl.Int8, False),
    "is_weekend": (pl.Boolean, True),
    "is_public_holiday": (pl.Boolean, True),
    "is_special_day": (pl.Boolean, True),         # only if announced by as_of
    "dst_transition": (pl.String, True),
    "price_d1": (pl.Float64, True),
    "price_d2": (pl.Float64, True),
    "price_d3": (pl.Float64, True),
    "price_d7": (pl.Float64, True),
    "d1_mean": (pl.Float64, True),
    "d1_min": (pl.Float64, True),
    "d1_max": (pl.Float64, True),
    "d7_mean": (pl.Float64, True),
    "load_fc_mw": (pl.Float64, True),
    "feature_set": (pl.String, False),
    "as_of": (UTC, False),
    "snapshot_ids": (pl.String, False),
}


# gold.forecasts (PHASE_D_PLAN.md §6, §10; D8, ADR-D06): live shadow forecasts, written before gate
# closure and never overwritten or backfilled. One row per interval x model. model_version names the
# training cutoff (weekly retrain, owner Q1); run_at < as_of always (checked on write and on scoring).
FORECASTS: dict[str, tuple[pl.DataType, bool]] = {
    "market": (pl.String, False),
    "zone": (pl.String, False),
    "delivery_date": (pl.Date, False),
    "interval_start_utc": (UTC, False),
    "interval_minutes": (pl.Int16, False),
    "model_id": (pl.String, False),
    "model_version": (pl.String, False),
    "run_kind": (pl.String, False),               # shadow
    "as_of": (UTC, False),                        # gate closure on D-1
    "run_at": (UTC, False),                       # when the forecast was made (< as_of)
    "train_cutoff": (pl.Date, False),             # last day of training data
    "q05": (pl.Float64, False),
    "q10": (pl.Float64, False),
    "q25": (pl.Float64, False),
    "q50": (pl.Float64, False),
    "q75": (pl.Float64, False),
    "q90": (pl.Float64, False),
    "q95": (pl.Float64, False),
    "crossing_rate_raw": (pl.Float64, False),
    "feature_missing": (pl.String, False),        # inputs missing at as_of (comma list, "" if none)
    "feature_snapshot_ids": (pl.String, False),
}

# gold.shadow_scores (D8): each shadow forecast settled after D's prices are known. status = scored |
# miss (no forecast was made before gate closure: a miss stays a miss, never backfilled).
SHADOW_SCORES: dict[str, tuple[pl.DataType, bool]] = {
    "zone": (pl.String, False),
    "delivery_date": (pl.Date, False),
    "model_id": (pl.String, False),
    "model_version": (pl.String, True),
    "status": (pl.String, False),
    "mae": (pl.Float64, True),
    "rmse": (pl.Float64, True),
    "crps": (pl.Float64, True),
    "coverage50": (pl.Float64, True),
    "coverage90": (pl.Float64, True),
    "rank_corr": (pl.Float64, True),
    "spec_id": (pl.String, True),
    "revenue": (pl.Float64, True),                # settled at actual prices, EUR
    "perfect_revenue": (pl.Float64, True),
    "capture": (pl.Float64, True),
    "forecast_hash": (pl.String, True),
}


# silver.ancillary_prices (PHASE_AB_PLAN.md §3.3, B4c; ENTSO-E design note 2026-11-27): the plan's
# columns plus what real ENTSO-E answers need: area_eic (German reserves are published per TSO
# area), quantity_mw (reserve capacity procured), price_type, doc_status (imbalance final vs
# intermediate), decided_at_utc (the reserve auction's allocation decision = when it was known;
# two FCR auctions can serve one SE3 day). Key: (product, area_eic, decided_at_utc, interval_start_utc).
ANCILLARY_PRICES: dict[str, tuple[pl.DataType, bool]] = {
    "market": (pl.String, False),
    "zone": (pl.String, False),
    "area_eic": (pl.String, False),
    "product": (pl.String, False),            # e.g. fcr_capacity_up_down, afrr_capacity_up, imbalance_excess
    "interval_start_utc": (UTC, False),
    "interval_end_utc": (UTC, False),
    "interval_minutes": (pl.Int16, False),
    "local_date": (pl.Date, False),
    "price": (pl.Float64, False),
    "currency": (pl.String, False),
    "unit": (pl.String, False),               # from the registry (entsoe.balancing.units)
    "quantity_mw": (pl.Float64, True),        # reserves: capacity procured; imbalance: null
    "price_type": (pl.String, False),         # marginal | average_bid | imbalance
    "doc_status": (pl.String, True),          # imbalance: final | intermediate; reserves: null
    "decided_at_utc": (UTC, True),            # reserves: auction decision time; imbalance: null
    "fetched_at_utc": (UTC, False),
    "series_complete": (pl.Boolean, False),   # ADR-B10
    "source_uri": (pl.String, False),
}
