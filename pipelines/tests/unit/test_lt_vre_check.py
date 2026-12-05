"""Tests for lt/vre_check.py (E3 renewable input check).

Observed-hour invariants run on real ENTSO-E A75 documents (owner fetch 2026-11-26, local-only,
skip in CI): every kept hour equals the mean of its sub-intervals as built by the silver pipeline,
a partial hour (ES 2025-10-26: ENTSO-E's own missing quarter-hour) is dropped and counted, never
averaged. Factor and comparison refusals use small arrays (pure arithmetic, no market data).
"""

from collections import defaultdict
from datetime import date, datetime, timedelta, timezone

import numpy as np
import pytest

from atlas_pipelines.core.markets import load_registry
from atlas_pipelines.lt import vre_check as v
from atlas_pipelines.sources import fuels
from atlas_pipelines.sources.entsoe import day_ahead as da
from atlas_pipelines.sources.entsoe import generation as gen
from atlas_pipelines.sources.entsoe import load
from conftest import FIXTURES, REPO

M = load_registry(REPO / "config" / "markets")["entsoe"]
FX = FIXTURES / "entsoe"
PSR = {"solar": "B16", "onwind": "B19", "offwind": "B18"}
needs_fx = pytest.mark.skipif(not (FX / "DE_LU_2026-11-18_normal_generation_actual.xml").exists(),
                              reason="no ENTSO-E generation fixtures (make fixture-entsoe-fundamentals)")


def parse(name):
    return load.parse_document((FX / name).read_bytes())


def eic(zone):
    return da.series_rule(M, zone).eic


def silver_hourly(doc, zone, day):
    """Independent route: the production silver builder, then the hourly mean of complete hours."""
    mapping, _ = fuels.load_mapping("entsoe")
    df, _ = gen.build_silver(doc, "actual", M, zone, day, datetime(2026, 11, 26, tzinfo=timezone.utc),
                             "fixture", mapping, None)
    out = defaultdict(dict)
    for tech, psr in PSR.items():
        rows = df.filter((df["source_type"] == psr) & (df["direction"] == "generation"))
        per = defaultdict(list)
        for a, mw, minutes in rows.select("interval_start_utc", "generation_mw", "interval_minutes").iter_rows():
            per[(a.replace(minute=0, tzinfo=None), minutes)].append(mw)
        out[tech] = {h: sum(x) / (60 // m) for (h, m), x in per.items() if len(x) == 60 // m}
    return out


@needs_fx
def test_normal_day_matches_the_silver_builder_hour_by_hour():
    doc = parse("DE_LU_2026-11-18_normal_generation_actual.xml")
    got, partial = v.hourly_generation(doc, eic("DE_LU"), PSR)
    ref = silver_hourly(doc, "DE_LU", date(2026, 11, 18))
    start, end = M.day_bounds_utc(date(2026, 11, 18))
    for tech in PSR:
        assert partial[tech] == 0
        in_day = {h: x for h, x in got[tech].items() if start.replace(tzinfo=None) <= h < end.replace(tzinfo=None)}
        assert len(in_day) == 24
        assert in_day.keys() == ref[tech].keys()
        for h, x in in_day.items():
            assert x == pytest.approx(ref[tech][h], abs=1e-9)


@needs_fx
def test_fall_back_day_has_25_hours():
    doc = parse("DE_LU_2025-10-26_fall_back_generation_actual.xml")
    got, _ = v.hourly_generation(doc, eic("DE_LU"), PSR)
    start, end = M.day_bounds_utc(date(2025, 10, 26))
    s, e = start.replace(tzinfo=None), end.replace(tzinfo=None)
    assert (e - s) == timedelta(hours=25)
    for tech in ("onwind", "offwind"):
        assert len([h for h in got[tech] if s <= h < e]) == 25


@needs_fx
def test_partial_hour_is_dropped_and_counted_not_averaged():
    # ENTSO-E's own ES document for 2025-10-26 lacks one quarter-hour in its series.
    doc = parse("ES_2025-10-26_fall_back_generation_actual.xml")
    got, partial = v.hourly_generation(doc, eic("ES"), PSR)
    start, end = M.day_bounds_utc(date(2025, 10, 26))
    s, e = start.replace(tzinfo=None), end.replace(tzinfo=None)
    for tech in ("solar", "onwind"):
        assert partial[tech] >= 1
        assert len([h for h in got[tech] if s <= h < e]) == 25 - partial[tech]


@needs_fx
def test_other_zone_and_consumption_series_are_ignored():
    doc = parse("DE_LU_2026-11-18_normal_generation_actual.xml")
    got, _ = v.hourly_generation(doc, eic("ES"), PSR)
    assert got == {}


def test_fetch_windows_cover_the_year_with_margin_in_whole_days():
    w = v.fetch_windows(2024, 2)
    assert w[0][0] == datetime(2023, 12, 31, tzinfo=timezone.utc)
    assert w[-1][1] == datetime(2025, 1, 2, tzinfo=timezone.utc)
    assert w[0][1] == w[1][0]
    for a, b in w:
        assert (b - a) % timedelta(days=1) == timedelta(0)
        assert b - a <= timedelta(days=366)
    with pytest.raises(ValueError):
        v.fetch_windows(2024, 0)


def test_request_params_use_actual_generation_per_type():
    a, b = v.fetch_windows(2023, 2)[0]
    p = v.request_params("10YFR-RTE------C", "B19", a, b)
    assert p == {"documentType": "A75", "processType": "A16", "in_Domain": "10YFR-RTE------C", "psrType": "B19",
                 "periodStart": "202212310000", "periodEnd": b.strftime("%Y%m%d%H%M")}
    assert "securityToken" not in p


def test_energy_factor_and_refusals():
    obs, mod = np.array([1.0, 2.0, 3.0]), np.array([2.0, 2.0, 2.0])
    assert v.energy_factor(obs, mod) == pytest.approx(1.0)
    assert v.energy_factor(obs, mod * 2) == pytest.approx(0.5)
    with pytest.raises(ValueError):
        v.energy_factor(np.zeros(3), mod)
    with pytest.raises(ValueError):
        v.energy_factor(obs, np.zeros(3))


def test_compare_refuses_misaligned_empty_or_non_finite():
    obs = np.array([1.0, 2.0, 3.0])
    r = v.compare(obs, obs * 1.2, capacity_mw=4.0)
    assert r["energy_ratio"] == pytest.approx(1.2)
    assert r["model_peak_cf"] == pytest.approx(0.9)
    assert r["correlation"] == pytest.approx(1.0)
    with pytest.raises(ValueError):
        v.compare(obs, obs[:2], 4.0)
    with pytest.raises(ValueError):
        v.compare(np.array([]), np.array([]), 4.0)
    with pytest.raises(ValueError):
        v.compare(np.array([1.0, np.nan]), np.array([1.0, 1.0]), 4.0)


def test_fetch_requests_from_the_real_configs():
    import yaml
    cfg = yaml.safe_load((REPO / "config/lt/vre_check.yaml").read_text())
    nz = M.raw["entsoe"]["neighbour_zones"]
    reqs = v.fetch_requests(cfg, nz)
    fetch_zones = [z for z, c in cfg["zones"].items() if c["observed"] == "fetch"]
    assert len(reqs) == len(fetch_zones) * 2 * cfg["fetch_windows_per_year"] * len(cfg["techs"])
    assert {r["eic"] for r in reqs if r["zone"] == "FR"} == {nz["FR"]["eic"]}
    assert len({r["stem"] for r in reqs}) == len(reqs)          # one file per request, never overwritten
    with pytest.raises(ValueError):
        v.fetch_requests(cfg, {k: x for k, x in nz.items() if k != "FR"})


IRENA_TEXT = """# comment line
Country/area,Technology,Grid connection,Year,Electricity capacity statistics
Germany,Solar photovoltaic,OnGrid,2023,100.0
Germany,Solar photovoltaic,OffGrid,2023,1.0
Germany,Solar photovoltaic,OnGrid,2024,200.0
Germany,Onshore wind energy,OnGrid,2023,
Spain,Total renewable energy,OnGrid,2023,999.0
"""


def test_irena_totals_sum_grid_types_skip_empty_and_other_years():
    got = v.irena_totals(IRENA_TEXT, {"DE": "Germany", "ES": "Spain"},
                         {"solar": "Solar photovoltaic", "onwind": "Onshore wind energy"}, 2023)
    assert got == {("DE", "solar"): 101.0}


def test_capacity_scales_refuse_what_a_factor_cannot_express():
    scales, refused = v.capacity_scales({("DE", "solar"): 50.0, ("NL", "offwind"): 7.0, ("CH", "solar"): 0.0},
                                        {("DE", "solar"): 75.0, ("NL", "offwind"): 3.5, ("CH", "solar"): 6.0})
    assert scales == {("DE", "solar"): 1.5, ("NL", "offwind"): 0.5}
    assert [r["key"] for r in refused] == [["CH", "solar"]]
    _, refused = v.capacity_scales({("XX", "solar"): 1.0}, {})
    assert refused[0]["reason"] == "no IRENA total"


def test_select_factors_screens_partial_observed_series_and_falls_back_to_the_median():
    fits = {"A": {"solar": {"k": 0.6, "observed_peak_cf": 0.7}, "wind": {"k": None, "observed_peak_cf": 0.0}},
            "B": {"solar": {"k": 0.8, "observed_peak_cf": 0.6}},
            "C": {"solar": {"k": 0.7, "observed_peak_cf": 0.9}},
            "N": {"solar": {"k": 0.02, "observed_peak_cf": 0.02}}}      # partial series: no fit
    k, decision = v.select_factors(fits, 0.5)
    assert k["A"]["solar"] == 0.6 and decision["A"]["solar"] == "fitted"
    assert k["N"]["solar"] == pytest.approx(0.7)                       # median of 0.6, 0.7, 0.8
    assert decision["N"]["solar"].startswith("median of 3 accepted")
    assert "wind" not in k.get("A", {})                                # nothing accepted: no factor
    assert decision["A"]["wind"].startswith("no factor")


MIXED = REPO / "local_only/lt/raw/entsoe-vre-20261205T052616Z/FR_2024_w1_B19_A75_A16.xml"


@pytest.mark.skipif(not MIXED.exists(), reason="owner-run neighbour fetch not present (local-only)")
def test_document_switching_from_60_to_15_minutes_keeps_complete_hours_on_both_sides():
    doc = load.parse_document(MIXED.read_bytes())
    got, partial = v.hourly_generation(doc, M.raw["entsoe"]["neighbour_zones"]["FR"]["eic"], {"onwind": "B19"})
    by_res = {}
    for s in doc.series:
        for p in s.periods:
            for _, a, _b, _x in da.expand(p, s.curve_type):
                by_res.setdefault(p.minutes, []).append(a)
    assert set(by_res) == {15, 60}
    first15 = min(by_res[15]).replace(tzinfo=None)
    assert any(h < first15 for h in got["onwind"]) and any(h >= first15 for h in got["onwind"])
    # each hour of the window is either kept or counted as partial, never both, never lost
    hours = {a.replace(minute=0, tzinfo=None) for xs in by_res.values() for a in xs}
    assert len(got["onwind"]) + partial["onwind"] == len(hours)


def test_factor_rows_cover_every_bus_with_zone_k_or_the_median():
    k = {"Z1": {"solar": 0.6}, "Z2": {"solar": 0.8, "onwind": 1.2}}
    rows, src = v.factor_rows(k, {"Z1": ["A1", "A2"], "Z2": ["B1"]},
                              {"AA": ["A1", "A2"], "BB": ["B1"], "CC": ["C1"]}, ["solar", "onwind"])
    got = {(b, t): x for b, t, x in rows}
    assert got[("A1", "solar")] == got[("A2", "solar")] == 0.6
    assert got[("C1", "solar")] == pytest.approx(0.7) and src["C1"]["solar"] == "median of 2 zones"
    assert got[("A1", "onwind")] == 1.2                  # median of one zone's onwind k
    assert len(rows) == 8
    rows, _ = v.factor_rows(k, {"Z1": ["A1"]}, {"CC": ["C1"]}, ["solar"], accepted={"Z1": {"solar": 0.6}})
    assert rows == [("C1", "solar", 0.6)]                # median over fitted factors only
    with pytest.raises(ValueError):
        v.factor_rows(k, {"Z1": ["A1"], "Z2": ["A1"]}, {"AA": ["A1"]}, ["solar"])
