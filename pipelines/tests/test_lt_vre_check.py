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
