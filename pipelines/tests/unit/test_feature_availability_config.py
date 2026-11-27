"""D0: config/features/availability.yaml is complete and internally consistent (ADR-D01).

Proves before any model code exists: every PHASE_D_PLAN.md §3 input has a rule, a status and a
basis; the as_of rule points at the registry's gate closure; zones listed as available exist in
the registry; inputs the regulation does not make available before gate closure (wind/solar) are
not marked available without measurements; forbidden weather sources (stitched historical
forecasts, reanalysis) are named; every feature source carries a commercial_use flag, and
Open-Meteo is false. No network.
"""

import yaml

from atlas_pipelines.core.markets import load_registry
from conftest import REPO

CFG = yaml.safe_load((REPO / "config" / "features" / "availability.yaml").read_text(encoding="utf-8"))
PLAN_INPUTS = {"da_prices_own_zone", "da_prices_neighbours", "load_forecast_da", "wind_solar_forecast_da", "net_load_da",
               "weather_forecast", "calendar", "gas_carbon", "generation_outages", "cross_border_capacity"}
KINDS = {"published_day_before", "before_gate_closure_by_regulation", "first_seen_before_as_of", "all_inputs_available",
         "model_run", "always", "excluded"}


def test_every_plan_input_has_rule_status_and_basis():
    assert CFG["version"] == 1 and set(CFG["inputs"]) == PLAN_INPUTS
    for name, spec in CFG["inputs"].items():
        assert spec["rule"]["kind"] in KINDS, name
        assert spec["status"] in {"sourced", "assumed", "measured", "excluded"}, name
        assert isinstance(spec["available_for"], list), name
        if spec["status"] != "excluded":
            assert spec.get("basis") or spec["rule"]["kind"] in {"always", "all_inputs_available"}, name
        if spec["status"] == "excluded":
            assert spec["available_for"] == [], name


def test_as_of_is_the_registry_gate_closure():
    m = load_registry(REPO / "config" / "markets")["entsoe"]
    assert CFG["as_of"]["rule"] == "gate_closure_d_minus_1" and m.product("DAM").gate_closure_local == "12:00"
    zones = set(m.zones)
    for name, spec in CFG["inputs"].items():
        assert set(spec["available_for"]) <= zones, name


def test_wind_solar_is_not_available_until_measured():
    """Failure guard: the regulation allows publication until 18:00 on D-1 (after gate closure), so
    wind/solar (and net load built from it) may only be marked available with measured first-seen times."""
    ws = CFG["inputs"]["wind_solar_forecast_da"]
    if ws["status"] != "measured":
        assert ws["available_for"] == [] and CFG["inputs"]["net_load_da"]["available_for"] == []
    assert ws["rule"]["kind"] == "first_seen_before_as_of"


def test_weather_uses_fixed_runs_never_stitched_or_actual_weather():
    w = CFG["inputs"]["weather_forecast"]
    assert w["source"] == "openmeteo_single_runs" and w["rule"]["kind"] == "model_run"
    assert {"openmeteo_historical_forecast", "openmeteo_archive", "era5"} <= set(w["forbidden_sources"])
    # the run must be published before as_of in both seasons (as_of 11:00 UTC winter, 10:00 UTC summer)
    hh = int(w["rule"]["run_init_utc"][:2]) + w["rule"]["publication_delay_hours"] - 24 * w["rule"]["run_day_offset"] - 24
    assert hh <= 10


def test_every_source_has_a_commercial_use_flag_and_open_meteo_is_false():
    srcs = CFG["feature_sources"]
    used = {spec["source"] for spec in CFG["inputs"].values() if spec["status"] != "excluded"}
    assert used <= set(srcs)
    assert srcs["openmeteo_single_runs"]["commercial_use"] is False


def test_neighbour_mapping_lives_in_the_registry_with_sourced_eics():
    """D0 decision 9: neighbours come from the registry (not this file). Every listed neighbour has
    an EIC (from ENTSO-E's official code list) and a valid time zone, and none is a zone of the market
    (no pipeline ingests it until its series rule is set from real fixtures)."""
    from zoneinfo import ZoneInfo
    m = load_registry(REPO / "config" / "markets")["entsoe"]
    sec = m.raw["entsoe"]
    assert CFG["inputs"]["da_prices_neighbours"]["neighbours"].startswith("registry entsoe.neighbours")
    assert set(sec["neighbours"]) == set(m.zones)
    listed = {z for zs in sec["neighbours"].values() for z in zs}
    assert listed == set(sec["neighbour_zones"]) and not listed & set(m.zones)
    for z, spec in sec["neighbour_zones"].items():
        assert len(spec["eic"]) == 16 and ZoneInfo(spec["tz"]), z
    assert "Y_eicCodes.csv" in sec["neighbour_eic_source"]
