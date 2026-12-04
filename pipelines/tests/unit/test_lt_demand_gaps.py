"""Demand-gap supplement logic on real data only (saved ENTSO-E documents, upstream's archive).

Called by pipelines-test; local-only inputs skip. No network. Mutations of real inputs test the
failure paths: wrong domain, forecast document, no-data acknowledgement, incomplete hour,
overlap mismatch, zero as missing, and the guarantee that nothing is filled.
"""
import re
from datetime import date, datetime, timedelta

import polars as pl
import pytest
import yaml

from atlas_pipelines.lt import demand_gaps as g
from atlas_pipelines.sources.entsoe import day_ahead as da
from atlas_pipelines.sources.entsoe import load as entsoe_load
from conftest import FIXTURES, REPO

FX = FIXTURES / "entsoe"
ACTUAL = FX / "DE_LU_2026-11-18_normal_load_actual.xml"
FORECAST = FX / "DE_LU_2026-11-18_normal_load_forecast_da.xml"
NO_DATA = FX / "DE_LU_future_no_data.xml"
DE_LU = "10Y1001A1001A82H"
CFG = yaml.safe_load((REPO / "config/lt/demand_gaps.yaml").read_text())

needs_docs = pytest.mark.skipif(not all(p.exists() for p in (ACTUAL, FORECAST, NO_DATA)),
                                reason="ENTSO-E load fixtures are local-only")
needs_archive = pytest.mark.skipif(not (REPO / CFG["archive"]["entsoe"]).exists(),
                                   reason="PyPSA-Eur demand archive is local-only")


def quarter_hours(raw: bytes):
    doc = entsoe_load.parse_document(raw)
    (s,) = [s for s in doc.series if s.zone_eic == DE_LU]
    return [(a, v) for p in s.periods for _, a, _, v in da.expand(p, s.curve_type)]


@needs_docs
def test_complete_hours_are_means_of_all_four_quarters():
    raw = ACTUAL.read_bytes()
    h = g.hourly_from_document(raw, DE_LU)
    assert h.problem is None and h.incomplete == []
    q = quarter_hours(raw)
    assert len(h.values) == len(q) // 4 == 24
    first = q[0][0].replace(tzinfo=None)
    assert h.values[first] == pytest.approx(sum(v for _, v in q[:4]) / 4)


@needs_docs
def test_hour_missing_a_quarter_is_incomplete_not_averaged():
    raw = ACTUAL.read_text(encoding="utf-8")
    # Drop the last quarter-hour: Period ends 15 min earlier and its last Point goes.
    raw = re.sub(r"(<Period>\s*<timeInterval>\s*<start>[^<]+</start>\s*<end>)2026-11-18T23:00Z", r"\g<1>2026-11-18T22:45Z", raw)
    raw = re.sub(r"\s*<Point>\s*<position>96</position>\s*<quantity>[^<]+</quantity>\s*</Point>", "", raw)
    h = g.hourly_from_document(raw.encode(), DE_LU)
    assert h.problem is None
    assert h.incomplete == [datetime(2026, 11, 18, 22)]
    assert datetime(2026, 11, 18, 22) not in h.values and len(h.values) == 23


@needs_docs
def test_wrong_domain_forecast_and_no_data_are_refused():
    assert "other domains" in g.hourly_from_document(ACTUAL.read_bytes(), "10YFR-RTE------C").problem
    assert "unexpected document" in g.hourly_from_document(FORECAST.read_bytes(), DE_LU).problem
    assert "acknowledgement" in g.hourly_from_document(NO_DATA.read_bytes(), DE_LU).problem


@needs_docs
def test_overlap_check_passes_on_identical_and_fails_on_two_percent():
    vals = g.hourly_from_document(ACTUAL.read_bytes(), DE_LU).values
    hours = sorted(vals)
    gap = {hours[5]}
    archive = {h: v for h, v in vals.items() if h not in gap}
    ok = g.overlap_check(vals, archive, gap, 0.01, 12)
    assert ok["passed"] and ok["hours_compared"] == 23 and ok["max_rel_diff"] == 0
    archive[hours[10]] *= 1.02
    bad = g.overlap_check(vals, archive, gap, 0.01, 12)
    assert not bad["passed"] and bad["over_tolerance"] == [hours[10].isoformat()]
    few = {h: archive[h] for h in hours[:6] if h not in gap}
    assert not g.overlap_check(vals, few, gap, 0.01, 12)["passed"]   # too little overlap


@needs_docs
def test_supplement_holds_only_gap_hours_and_refuses_on_mismatch():
    raw = ACTUAL.read_bytes()
    vals = g.hourly_from_document(raw, DE_LU).values
    hours = sorted(vals)
    gaps = [("DE", hours[3]), ("DE", hours[4])]
    archive = pl.DataFrame({"utc": hours, "DE": [None if h in (hours[3], hours[4]) else vals[h] for h in hours]},
                           schema={"utc": pl.Datetime("us"), "DE": pl.Float64})
    cfg = {"eic": {"DE": DE_LU}, "tolerance_rel": 0.01, "min_overlap_hours": 12}
    docs = {("DE", hours[3].date()): {"raw": raw, "sha256": "abc", "file": "x.xml"}}
    # The document's day window starts 23:00 UTC the day before; gap hours are on 2026-11-18.
    rows, unresolved, checks = g.build_supplement(gaps, docs, archive, cfg)
    assert [(r["utc"], r["load_mw"]) for r in rows] == [(hours[3], vals[hours[3]]), (hours[4], vals[hours[4]])]
    assert unresolved == [] and checks[0]["result"] == "ok"
    shifted = archive.with_columns(pl.col("DE") * 1.05)
    rows, unresolved, _ = g.build_supplement(gaps, docs, shifted, cfg)
    assert rows == [] and {u["reason"] for u in unresolved} == {"overlap check failed"}
    rows, unresolved, _ = g.build_supplement(gaps, {}, archive, cfg)
    assert rows == [] and {u["reason"] for u in unresolved} == {"no fetched document"}


def test_request_is_actual_load_for_one_utc_day():
    q = g.request_params("10YFR-RTE------C", date(2023, 3, 26))
    assert q == {"documentType": "A65", "processType": "A16", "outBiddingZone_Domain": "10YFR-RTE------C",
                 "periodStart": "202303260000", "periodEnd": "202303270000"}
    assert g.requests_for([("FR", datetime(2023, 1, 12, 9)), ("FR", datetime(2023, 1, 12, 10)),
                           ("DK", datetime(2023, 1, 1))]) == [("DK", date(2023, 1, 1)), ("FR", date(2023, 1, 12))]


@needs_archive
def test_real_archive_2023_has_the_audited_fifteen_gaps():
    countries = yaml.safe_load((REPO / CFG["pypsa_config"]).read_text())["countries"]
    arcs = [g.read_archive(str(REPO / CFG["archive"][k]), countries, 2023) for k in ("entsoe", "opsd", "neso")]
    gaps = g.find_gaps(g.combined_load(arcs, countries, 2023), countries)
    assert len(gaps) == 15
    assert sum(t == datetime(2023, 1, 1) for _, t in gaps) == 9
    assert ("DK", datetime(2023, 10, 29)) in gaps and ("FR", datetime(2023, 3, 26)) in gaps
    assert set(CFG["eic"]) >= set(countries)


@needs_archive
def test_zero_is_missing_and_lower_priority_archive_fills_it():
    # Real 2018 rows, where both the ENTSO-E and OPSD archives have DE values.
    e = g.read_archive(str(REPO / CFG["archive"]["entsoe"]), ["DE"], 2018)
    o = g.read_archive(str(REPO / CFG["archive"]["opsd"]), ["DE"], 2018)
    t = datetime(2018, 6, 1, 12)
    assert e.filter(pl.col("utc") == t)["DE"][0] and o.filter(pl.col("utc") == t)["DE"][0]
    zeroed = e.with_columns(pl.when(pl.col("utc") == t).then(0.0).otherwise(pl.col("DE")).alias("DE"))
    both = g.combined_load([zeroed, o], ["DE"], 2018)
    assert both.filter(pl.col("utc") == t)["DE"][0] == o.filter(pl.col("utc") == t)["DE"][0]
    alone = g.combined_load([zeroed], ["DE"], 2018)
    assert alone.filter(pl.col("utc") == t)["DE"][0] is None          # missing stays missing
    assert g.find_gaps(alone, ["DE"]) == [("DE", t)] + [x for x in g.find_gaps(alone, ["DE"]) if x[1] != t]
    neighbour = alone.filter(pl.col("utc") == t + timedelta(hours=1))["DE"][0]
    assert neighbour == e.filter(pl.col("utc") == t + timedelta(hours=1))["DE"][0]   # nothing interpolated


@needs_archive
def test_owner_exception_interpolates_only_short_runs_between_observed_hours():
    # Real 2023 FR archive; blank real observed hours to create runs of 1, 2 and 3 hours.
    fr = g.read_archive(str(REPO / CFG["archive"]["entsoe"]), ["FR"], 2023)
    series = dict(zip(fr["utc"].to_list(), fr["FR"].to_list()))
    t = datetime(2023, 2, 7, 6)
    real = {h: series[h] for h in (t + timedelta(hours=k) for k in range(-1, 8))}
    assert all(v is not None for v in real.values())
    one, two = [t], [t + timedelta(hours=3), t + timedelta(hours=4)]
    three = [t + timedelta(hours=k) for k in (8, 9, 10)]
    blank = {**series, **{h: None for h in one + two + three}}
    est, unresolved = g.interpolate_short_runs(blank, one + two + three, 2)
    a, b = real[t - timedelta(hours=1)], real[t + timedelta(hours=1)]
    assert est[t] == pytest.approx(a + (b - a) / 2)
    a, b = real[t + timedelta(hours=2)], real[t + timedelta(hours=5)]
    assert est[two[0]] == pytest.approx(a + (b - a) / 3) and est[two[1]] == pytest.approx(a + 2 * (b - a) / 3)
    assert set(est) == set(one + two)                                       # 3-hour run refused
    assert {u["utc"] for u in unresolved} == {h.isoformat() for h in three}
    assert all("exceeds" in u["reason"] for u in unresolved)
    with pytest.raises(ValueError, match="observed"):
        g.interpolate_short_runs(series, [t], 2)                              # never overwrite observed
    first = datetime(2023, 1, 1)
    est, unresolved = g.interpolate_short_runs({**series, first: None}, [first], 2)
    assert est == {} and "neighbour" in unresolved[0]["reason"]             # year edge: no left neighbour


def test_latest_dir_never_crosses_years(tmp_path):
    # Directory names only (no data): a 2024 fetch must not be picked up by a 2023 build.
    from atlas_pipelines.lt.demand_gaps import dir_name, latest_dir
    legacy = tmp_path / "entsoe-demand-gaps-20261203T030728Z"
    y24 = tmp_path / dir_name("entsoe-demand-gaps", 2024, "20261204T120000Z")
    y23 = tmp_path / dir_name("entsoe-demand-gaps", 2023, "20261205T090000Z")
    for p in (legacy, y24):
        p.mkdir()
    assert latest_dir(tmp_path, "entsoe-demand-gaps", 2023, 2023) == legacy
    assert latest_dir(tmp_path, "entsoe-demand-gaps", 2024, 2023) == y24
    assert latest_dir(tmp_path, "entsoe-demand-gaps", 2025, 2023) is None
    y23.mkdir()                                                   # newer stamp wins within a year
    assert latest_dir(tmp_path, "entsoe-demand-gaps", 2023, 2023) == y23
    assert latest_dir(tmp_path, "operator-demand-gaps", 2023, 2023) is None


def test_estimate_run_limit_override_is_per_year_only():
    """Owner 2026-12-04: 2025 runs up to 5 h may be estimated (flagged, masked); other years stay at 2."""
    from atlas_pipelines.lt import demand_gaps as g

    cfg = {"method": "linear", "max_run_hours": 2, "max_run_hours_by_year": {2025: 5}}
    assert g.max_run_hours(cfg, 2025) == 5
    assert g.max_run_hours(cfg, 2023) == 2 and g.max_run_hours(cfg, 2024) == 2
    for bad in ({"method": "linear"}, {"method": "spline", "max_run_hours": 2},
                {"method": "linear", "max_run_hours": 2, "max_run_hours_by_year": {2025: "5"}}):
        with pytest.raises(ValueError):
            g.max_run_hours(bad, 2025)
