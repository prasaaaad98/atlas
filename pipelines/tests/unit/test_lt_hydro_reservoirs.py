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


# --- reservoir generation A75 B12 (real saved documents, owner-run fetch 2026-12-03) ----------

needs_gen = pytest.mark.skipif(not (FX / "SE03AC_2023_A75_A16_B12.xml").exists(),
                               reason="ENTSO-E fixtures are local-only")


def gen_doc(zone, year):
    return (FX / f"{zone}_{year}_A75_A16_B12.xml").read_bytes()


def gen(zone, year):
    return h.parse_generation(gen_doc(zone, year), EIC[zone], "B12")


@needs_gen
def test_hourly_document_gives_one_complete_year_of_hours():
    g = gen("SE03AC", 2023)
    assert g.problem is None and g.incomplete == () and len(g.generation) == 8760
    assert g.generation[datetime(2023, 1, 1, 0)] == 502.49          # first point of the real document (MW x 1 h)


@needs_gen
def test_quarter_hours_are_summed_to_mwh_and_mixed_resolutions_join():
    at = gen("AT00AC", 2023)                                         # PT15M all year
    assert at.generation[datetime(2023, 1, 1, 0)] == pytest.approx((63.2 + 73.6 + 69.2 + 70.8) / 4)
    se = gen("SE03AC", 2025)                                         # PT60M to 2025-12-01 23:00, then PT15M
    assert se.problem is None and len(se.generation) == 8760 and se.incomplete == ()
    assert se.generation[datetime(2025, 12, 1, 23)] == pytest.approx((1234.074 + 1211.29 + 1171.293 + 1170.624) / 4)


@needs_gen
def test_consumption_series_is_pumping_not_generation():
    at = gen("AT00AC", 2023)                                         # outBiddingZone series = consumption
    assert len(at.pumping) == 8760 and at.generation[datetime(2023, 1, 1)] == pytest.approx(69.2)
    assert gen("SE03AC", 2023).pumping == {}


@needs_gen
def test_partly_published_hours_and_absent_hours_stay_missing():
    es = gen("ES00AC", 2023)                                         # real: some quarter hours not published
    assert datetime(2023, 10, 1, 6) in es.incomplete and datetime(2023, 10, 1, 6) not in es.generation
    fr = gen("FR00AC", 2022)                                         # real: 58 hours in no Period at all
    assert datetime(2022, 1, 16, 3) not in fr.generation and len(fr.generation) == 8760 - 58
    weeks = h.weekly_energy(fr.generation, [datetime(2022, 1, 9, 23), datetime(2022, 1, 2, 23)], CET)
    assert weeks[datetime(2022, 1, 9, 23)] == {"mwh": None, "hours": 167, "expected": 168}
    assert weeks[datetime(2022, 1, 2, 23)]["mwh"] is not None


@needs_gen
def test_refusals_no_data_domain_unit_type_and_double_coverage():
    fi = gen("FI00AC", 2023)
    assert fi.no_data and fi.generation == {}
    assert "other domain" in h.parse_generation(gen_doc("SE03AC", 2023), EIC["SE04AC"], "B12").problem
    assert "psrType" in h.parse_generation(gen_doc("SE03AC", 2023), EIC["SE03AC"], "B11").problem
    raw = gen_doc("SE03AC", 2023)
    assert "unit" in h.parse_generation(raw.replace(b">MAW<", b">MWH<"), EIC["SE03AC"], "B12").problem
    a, b = raw.index(b"<TimeSeries>"), raw.index(b"</TimeSeries>") + len(b"</TimeSeries>")
    twice = raw[:b] + raw[a:b] + raw[b:]                             # same series sent twice
    assert "covered more than once" in h.parse_generation(twice, EIC["SE03AC"], "B12").problem


@needs_gen
def test_weekly_energy_follows_local_weeks_across_dst():
    g = gen("SE03AC", 2023).generation
    dst = datetime(2023, 3, 19, 23)                                  # 167-hour week (CET -> CEST)
    w = h.weekly_energy(g, [dst], CET)[dst]
    assert w["expected"] == 167 and w["hours"] == 167
    assert w["mwh"] == pytest.approx(sum(g[dst + timedelta(hours=k)] for k in range(167)))


@needs_gen
def test_implied_inflow_is_storage_change_plus_generation_and_skips_gaps():
    s = h.parse_weekly(doc("SE03AC", 2023), EIC["SE03AC"], CET).values
    weeks = sorted(s)
    g = h.weekly_energy(gen("SE03AC", 2023).generation, weeks, CET)
    end = h.implied_inflow(s, g, None, CET, "end")
    start = h.implied_inflow(s, g, None, CET, "start")
    w0, w1 = weeks[1], weeks[2]
    assert end[w1] == pytest.approx(s[w1] - s[w0] + g[w1]["mwh"])
    assert start[w0] == pytest.approx(s[w1] - s[w0] + g[w0]["mwh"])
    assert weeks[0] not in end                                        # first week: no earlier level / 2022 hours
    g[w1] = {"mwh": None, "hours": 100, "expected": 168}
    assert w1 not in h.implied_inflow(s, g, None, CET, "end")         # incomplete generation: omitted, not filled
    with pytest.raises(ValueError):
        h.implied_inflow(s, g, None, CET, "middle")


# --- seasonal reshape factors (patch 0008) ----------------------------------------------------

def _monthly(hourly):
    out = {}
    for t, v in hourly.items():
        out[t.month] = out.get(t.month, 0.0) + v
    return out


@needs_gen
def test_shape_factors_keep_the_model_total_and_take_the_observed_shape():
    observed = _monthly(gen("SE03AC", 2023).generation)              # a real, positive monthly profile
    model = {m: float(sum(1 for t in gen("SE03AC", 2023).generation if t.month == m)) * 1300 for m in range(1, 13)}
    f, why = h.shape_factors(model, observed, 0.25)                  # model: flat in time, same total within 25%
    assert why is None
    shaped = {m: model[m] * f[m] for m in model}
    assert sum(shaped.values()) == pytest.approx(sum(model.values()))
    for m in model:
        assert shaped[m] / sum(shaped.values()) == pytest.approx(observed[m] / sum(observed.values()))


@needs_gen
def test_shape_factors_refuse_unfit_observations():
    observed = _monthly(gen("SE03AC", 2023).generation)
    model = dict(observed)
    assert h.shape_factors(model, {m: v * 1.2 for m, v in observed.items()}, 0.25)[1] is None
    assert "outside" in h.shape_factors(model, {m: v * 1.3 for m, v in observed.items()}, 0.25)[1]
    assert "missing" in h.shape_factors(model, {m: v for m, v in observed.items() if m != 7}, 0.25)[1]
    assert "not positive" in h.shape_factors(model, {**observed, 2: -1.0}, 0.25)[1]
    assert "model" in h.shape_factors({**model, 5: 0.0}, observed, 0.25)[1]


def test_run_of_river_request_is_b11_for_nordic_zones_only():
    r = CFG["run_of_river"]
    assert r["psr_type"] == "B11" and set(r["zones"]) <= set(CFG["zones"])
    assert all(z[:2] in ("FI", "NO", "SE") for z in r["zones"])
    assert h.generation_params(EIC["SE03AC"], 2023, r["psr_type"])["psrType"] == "B11"


# --- within-country rebalance ------------------------------------------------------------------

@needs_gen
def test_sweden_publishes_no_run_of_river_but_norway_does():
    se = h.parse_generation((FX / "SE03AC_2023_A75_A16_B11.xml").read_bytes(), EIC["SE03AC"], "B11")
    no = h.parse_generation((FX / "NOS1AC_2023_A75_A16_B11.xml").read_bytes(), EIC["NOS1AC"], "B11")
    assert se.no_data and no.problem is None and len(no.generation) == 8760


@needs_gen
def test_rebalance_keeps_the_country_total_and_takes_the_observed_split():
    zones = ["SE01AC", "SE02AC", "SE03AC", "SE04AC"]
    observed = {z: sum(gen(z, 2023).generation.values()) for z in zones}      # real 2023 B12 (= all SE hydro)
    available = {"SE01AC": 19.0e6, "SE02AC": 38.0e6, "SE03AC": 7.8e6, "SE04AC": 0.7e6}   # test model split
    ror = {"SE01AC": 0.1e6, "SE02AC": 9.0e6, "SE03AC": 2.6e6, "SE04AC": 0.1e6}
    new = h.rebalance(available, ror, observed)
    assert sum(new[z] + ror[z] for z in zones) == pytest.approx(sum(available.values()))
    for z in zones:
        assert (new[z] + ror[z]) / sum(available.values()) == pytest.approx(observed[z] / sum(observed.values()))
    with pytest.raises(ValueError, match="not positive"):
        h.rebalance(available, {**ror, "SE04AC": 5e6}, observed)            # ror alone exceeds the zone's share
    with pytest.raises(ValueError, match="zones differ"):
        h.rebalance(available, ror, {z: observed[z] for z in zones[:3]})


@needs_gen
def test_shape_factors_can_set_a_new_total_and_compare_with_ror_included():
    observed = _monthly(gen("SE03AC", 2023).generation)
    model = {m: v * 0.5 for m, v in observed.items()}                        # half the observed volume
    assert "outside" in h.shape_factors(model, observed, 0.25)[1]
    so = sum(observed.values())
    f, why = h.shape_factors(model, observed, 0.25, new_total=0.8 * so, compare_extra=0.2 * so)
    assert why is None and sum(model[m] * f[m] for m in model) == pytest.approx(0.8 * so)
