"""Hydro reservoir inputs for LT rolling-horizon solves (atlas_pipelines.lt.hydro_reservoirs).

Called by pipelines-test; no network. Parser and target tests run on real saved ENTSO-E documents
once the owner-run fetch exists (local-only; they skip otherwise).
"""
import yaml

from atlas_pipelines.lt import hydro_reservoirs as h
from conftest import REPO

CFG = yaml.safe_load((REPO / "config/lt/hydro_reservoirs.yaml").read_text())


def test_request_is_one_area_one_calendar_year():
    assert h.request_params("10Y1001A1001A46L", 2023) == {
        "documentType": "A72", "processType": "A16", "in_Domain": "10Y1001A1001A46L",
        "periodStart": "202301010000", "periodEnd": "202401010000"}


def test_config_maps_every_modelled_reservoir_zone_once():
    # Buses holding PyPSA-Eur "hydro" (reservoir) storage units in the 2023 runs.
    reservoir_buses = {"AT00AC", "BE00AC", "CH00AC", "CZ00AC", "DE00AC", "ES00AC", "FI00AC", "FR00AC",
                       "NOM1AC", "NON1AC", "NOS1AC", "NOS2AC", "NOS5AC", "PL00AC", "PT00AC",
                       "SE01AC", "SE02AC", "SE03AC", "SE04AC"}
    assert set(CFG["zones"]) == reservoir_buses
    eics = [v["eic"] for v in CFG["zones"].values()]
    assert len(eics) == len(set(eics))
    for c in CFG["cross_check"].values():
        assert set(c["zones"]) <= set(CFG["zones"])


# --- real saved documents (owner-run fetch 2026-12-03; local-only) -----------------------------

from datetime import datetime, timedelta  # noqa: E402

import pytest  # noqa: E402

from conftest import FIXTURES  # noqa: E402

FX = FIXTURES / "entsoe" / "hydro"
CET = CFG["week_tz"]
EIC = {**{z: v["eic"] for z, v in CFG["zones"].items()}, **{c: v["eic"] for c, v in CFG["cross_check"].items()}}
needs_fx = pytest.mark.skipif(not (FX / "SE03AC_2023_A72_A16.xml").exists(), reason="ENTSO-E fixtures are local-only")


def doc(label, year):
    return (FX / f"{label}_{year}_A72_A16.xml").read_bytes()


@needs_fx
def test_weeks_are_local_calendar_weeks_across_dst():
    w = h.parse_weekly(doc("SE03AC", 2023), EIC["SE03AC"], CET)
    assert w.problem is None and len(w.values) == 53
    assert w.values[datetime(2022, 12, 25, 23)] == 1579000          # first point of the real document
    assert datetime(2023, 3, 26, 22) in w.values                    # Monday 00:00 CEST = 22:00 UTC
    assert datetime(2023, 10, 29, 23) in w.values                   # back to CET
    assert datetime(2023, 3, 26, 23) not in w.values                # a 168 h UTC step would be wrong


@needs_fx
def test_portugal_weeks_follow_lisbon_time():
    w = h.parse_weekly(doc("PT00AC", 2023), EIC["PT00AC"], "Europe/Lisbon")
    assert w.problem is None and datetime(2023, 1, 2, 0) in w.values and datetime(2023, 4, 2, 23) in w.values
    assert h.parse_weekly(doc("PT00AC", 2023), EIC["PT00AC"], CET).problem   # wrong zone: refused


@needs_fx
def test_a03_omitted_position_carries_and_gap_between_periods_stays_missing():
    # Real NO1 2016: period 1 omits position 18 (A03: week 17's value holds); no period covers the
    # week from 2016-05-08 22:00 UTC.
    w = h.parse_weekly(doc("NOS1AC", 2016), EIC["NOS1AC"], CET)
    assert w.problem is None
    wk17, wk18 = sorted(w.values)[16:18]
    assert w.values[wk18] == w.values[wk17]
    assert datetime(2016, 5, 8, 22) not in w.values
    assert h.missing_weeks(w.values, CET) == [datetime(2016, 5, 8, 22)]


@needs_fx
def test_no_data_wrong_domain_and_wrong_unit_are_refused():
    ack = h.parse_weekly(doc("PL00AC", 2024), EIC["PL00AC"], CET)
    assert ack.no_data and ack.values == {}
    assert "other domain" in h.parse_weekly(doc("SE03AC", 2023), EIC["SE04AC"], CET).problem
    raw = doc("SE03AC", 2023).replace(b"<quantity_Measure_Unit.name>MWH", b"<quantity_Measure_Unit.name>MAW")
    assert "unit" in h.parse_weekly(raw, EIC["SE03AC"], CET).problem
    raw = doc("SE03AC", 2023).replace(b"<resolution>P7D", b"<resolution>P1D")
    assert "resolution" in h.parse_weekly(raw, EIC["SE03AC"], CET).problem


@needs_fx
def test_boundary_week_must_agree_between_years():
    a = h.parse_weekly(doc("SE03AC", 2022), EIC["SE03AC"], CET).values
    b = h.parse_weekly(doc("SE03AC", 2023), EIC["SE03AC"], CET).values
    shared = sorted(set(a) & set(b))
    assert shared and all(a[w] == b[w] for w in shared)
    merged, conflicts = h.merge([a, b])
    assert conflicts == [] and len(merged) == len(set(a) | set(b))
    bad = dict(b)
    bad[shared[0]] += 1
    merged, conflicts = h.merge([a, bad])
    assert shared[0] not in merged and len(conflicts) == 1        # dropped, reported, never averaged


@needs_fx
def test_sweden_zones_add_up_to_country_total():
    zones = {z: h.parse_weekly(doc(z, 2023), EIC[z], CET).values for z in CFG["cross_check"]["SE"]["zones"]}
    total = h.parse_weekly(doc("SE", 2023), EIC["SE"], CET).values
    r = h.cross_check(zones, total, CFG["cross_check"]["SE"]["zones"])
    assert r["weeks_compared"] == 53 and r["max_rel_diff"] == 0
    zones["SE01AC"] = {w: v * 1.05 for w, v in zones["SE01AC"].items()}
    assert h.cross_check(zones, total, CFG["cross_check"]["SE"]["zones"])["weeks_over_1pct"] > 0


@needs_fx
def test_fraction_is_of_the_observed_maximum_and_week_lookup_is_exact():
    vals = h.parse_weekly(doc("SE03AC", 2023), EIC["SE03AC"], CET).values
    frac, peak, peak_week = h.fractions(vals)
    assert peak == max(vals.values()) and frac[peak_week] == 1 and all(0 < f <= 1 for f in frac.values())
    w = datetime(2023, 3, 26, 22)
    assert h.week_of(vals, w, CET) == w
    assert h.week_of(vals, w - timedelta(hours=1), CET) == datetime(2023, 3, 19, 23)   # 167-hour DST week
    assert h.week_of(vals, datetime(2030, 1, 1), CET) is None


def test_generation_request_is_reservoir_hydro_for_one_zone_and_year():
    assert h.generation_params("10Y1001A1001A46L", 2023, "B12") == {
        "documentType": "A75", "processType": "A16", "in_Domain": "10Y1001A1001A46L", "psrType": "B12",
        "periodStart": "202301010000", "periodEnd": "202401010000"}
    g = CFG["generation"]
    assert g["psr_type"] == "B12" and set(g["zones"]) <= set(CFG["zones"])
    # only zones that publish reservoir filling (BE, CZ, DE_LU, PL do not)
    assert not set(g["zones"]) & {"BE00AC", "CZ00AC", "DE00AC", "PL00AC"}
