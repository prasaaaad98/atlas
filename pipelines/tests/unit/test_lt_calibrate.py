"""LT price-shape calibration (E3) on REAL stored ENTSO-E prices (local lake; skipped when absent).

No invented prices: "observed" is real DE_LU, the "model" is Spain's real prices for the same hours
(a deliberately different distribution; plumbing and math, not a model claim). Ties are made by
rounding those real prices. Failure tests: non-finite price, thin season, wrong fit years, leakage
(fit year scored out of sample and vice versa), unfitted season, bad season config, unknown method.
"""
from datetime import date

import numpy as np
import polars as pl
import pytest

from atlas_pipelines.lt import calibrate as cal
from test_lt_compare import observed

CFG = {"calibration_version": "test", "seasons": {"all": list(range(1, 13))}, "min_fit_hours_per_season": 100,
       "candidates": {"identity": {}, "variance_scaling": {}, "quantile_mapping": {"knots": 201}}}


@pytest.fixture(scope="module")
def pairs():
    de = observed("DE_LU", date(2023, 1, 15), 9).sort("interval_start_utc")
    es = observed("ES", date(2023, 1, 15), 9).sort("interval_start_utc")
    if de["interval_start_utc"].to_list() != es["interval_start_utc"].to_list():
        pytest.skip("stored DE_LU and ES hours differ")
    return pl.DataFrame({"interval_start_utc": de["interval_start_utc"], "model": es["price"], "observed": de["price"]})


def test_identity_and_variance_scaling(pairs):
    ident = cal.apply(cal.fit("identity", pairs, CFG, "DE_LU", [2023]), pairs.select("interval_start_utc", "model"))
    assert ident["calibrated"].to_list() == pairs["model"].to_list()
    vs = cal.apply(cal.fit("variance_scaling", pairs, CFG, "DE_LU", [2023]), pairs.select("interval_start_utc", "model"))
    o = pairs["observed"].to_numpy()
    assert np.isclose(vs["calibrated"].mean(), o.mean()) and np.isclose(vs["calibrated"].to_numpy().std(), o.std())
    # order of hours is the model's: the correction is monotone
    assert vs["calibrated"].rank().to_list() == pairs["model"].rank().to_list()


def test_quantile_mapping_restores_the_observed_distribution_in_sample(pairs):
    art = cal.fit("quantile_mapping", pairs, CFG, "DE_LU", [2023])
    c = cal.apply(art, pairs.select("interval_start_utc", "model"))["calibrated"].to_numpy()
    o = pairs["observed"].to_numpy()
    assert c.min() == pytest.approx(o.min()) and c.max() == pytest.approx(o.max())
    # Real model prices repeat (27 of 216 ES hours at 4.16 EUR/MWh); a tied price takes the mean of its
    # observed quantiles, so single quantiles may move but the mean is kept and the map stays monotone.
    assert c.mean() == pytest.approx(o.mean(), abs=0.01 * (o.max() - o.min()))
    order = np.argsort(pairs["model"].to_numpy(), kind="stable")
    assert (np.diff(c[order]) >= -1e-9).all()
    assert art["training_hours"] == pairs.height and len(art["training_pairs_sha256"]) == 64


def test_tied_model_prices_map_to_the_mean_of_their_observed_quantiles(pairs):
    tied = pairs.with_columns((pl.col("model") / 10).round() * 10)          # real prices, rounded -> ties
    art = cal.fit("quantile_mapping", tied, CFG, "DE_LU", [2023])
    kx = art["params"]["all"]["model_knots"]
    assert kx == sorted(set(kx))                                            # strictly increasing knots
    out = cal.apply(art, tied.select("interval_start_utc", "model"))
    per_value = out.group_by("model").agg(pl.col("calibrated").n_unique())
    assert per_value["calibrated"].max() == 1                               # one value per tied price


def test_outside_fitted_range_keeps_the_end_offset(pairs):
    art = cal.fit("quantile_mapping", pairs, CFG, "DE_LU", [2023])
    p = art["params"]["all"]
    hi = pairs.head(1).with_columns(pl.lit(p["model_knots"][-1] + 50.0).alias("model"))
    assert cal.apply(art, hi.select("interval_start_utc", "model"))["calibrated"][0] == pytest.approx(p["observed_knots"][-1] + 50.0)


def test_refused_fits(pairs):
    nan = pairs.with_columns(pl.when(pl.int_range(pl.len()) == 3).then(float("nan")).otherwise(pl.col("model")).alias("model"))
    with pytest.raises(ValueError, match="non-finite"):
        cal.fit("quantile_mapping", nan, CFG, "DE_LU", [2023])
    with pytest.raises(ValueError, match="fit hours"):
        cal.fit("quantile_mapping", pairs.head(50), CFG, "DE_LU", [2023])
    with pytest.raises(ValueError, match="fit years"):
        cal.fit("quantile_mapping", pairs, CFG, "DE_LU", [2024])
    with pytest.raises(ValueError, match="unknown"):
        cal.fit("magic", pairs, CFG, "DE_LU", [2023])
    with pytest.raises(ValueError, match="duplicate"):
        cal.fit("identity", pl.concat([pairs, pairs.head(1)]), CFG, "DE_LU", [2023])
    with pytest.raises(ValueError, match="months 1..12"):
        cal.season_of({"a": [1, 2]})
    with pytest.raises(ValueError, match="month 1"):
        cal.season_of({"a": list(range(1, 13)), "b": [1]})


def test_apply_never_fills_and_needs_every_season(pairs):
    art = cal.fit("quantile_mapping", pairs, CFG, "DE_LU", [2023])
    bad = pairs.select("interval_start_utc", "model").with_columns(
        pl.when(pl.int_range(pl.len()) == 0).then(None).otherwise(pl.col("model")).alias("model"))
    with pytest.raises(ValueError, match="never filled"):
        cal.apply(art, bad)
    winter_only = {**art, "params": {"w": art["params"]["all"]}, "seasons": {"w": [12, 1, 2], "rest": list(range(3, 12))}}
    later = pairs.select("interval_start_utc", "model").with_columns(pl.col("interval_start_utc").dt.offset_by("90d"))
    with pytest.raises(ValueError, match="no fitted parameters"):
        cal.apply(winter_only, later)


def test_leakage_labels():
    art = {"fit_years": [2023]}
    assert cal.score_label(art, 2023, True) == "in_sample"
    assert cal.score_label(art, 2024, False) == "out_of_sample"
    with pytest.raises(ValueError, match="fit year"):
        cal.score_label(art, 2023, False)
    with pytest.raises(ValueError, match="mislabel"):
        cal.score_label(art, 2025, True)


def test_pass_rule_needs_both_parts():
    # Measured DE_LU index totals (ADR-E09, 1h): 2024 39,855; 2025 46,863 -> naive error -15.0%.
    m, ck = cal.pass_rule(44_000.0, 46_863.0, 39_855.0, 46_863.0)
    assert m["within_tolerance"] and m["beats_naive"] and ck.passed
    m, ck = cal.pass_rule(40_000.0, 46_863.0, 39_855.0, 46_863.0)      # -14.6%: inside 15% but ~ naive
    assert m["within_tolerance"] and m["beats_naive"] and ck.passed
    m, ck = cal.pass_rule(53_880.0, 46_863.0, 39_855.0, 46_863.0)      # +14.97%: within 15%, worse than naive
    assert m["within_tolerance"] and not m["beats_naive"] and not ck.passed
    m, ck = cal.pass_rule(60_000.0, 46_863.0, 39_855.0, 46_863.0)      # +28%: outside tolerance
    assert not m["within_tolerance"] and not ck.passed
    with pytest.raises(ValueError):
        cal.pass_rule(1.0, 0.0, 1.0, 1.0)


DCFG = {**CFG, "candidates": {**CFG["candidates"], "daily_shape_mapping": {"knots": 201}}}


def full_days(pairs):
    day = pl.col("interval_start_utc").dt.date()
    return pairs.filter(pl.len().over(day) == 24)


def test_daily_shape_mapping_restores_within_day_spread_in_sample(pairs):
    # Flatten Spain's real prices within each day to 30% of their deviation (the 2023 model's flaw:
    # TB2 ratio 0.20); the mapping must bring the within-day spread back to the observed one.
    day = pl.col("interval_start_utc").dt.date()
    p = full_days(pairs).with_columns((pl.col("model").mean().over(day)
                                       + 0.3 * (pl.col("model") - pl.col("model").mean().over(day))).alias("model"))
    art = cal.fit("daily_shape_mapping", p, DCFG, "DE_LU", [2023])
    assert art["params"]["all"]["days"] == p.height // 24
    c = cal.apply(art, p.select("interval_start_utc", "model"))
    dev = lambda df, col: (df[col] - df.select(pl.col(col).mean().over(day))[col]).to_numpy()
    # In sample the within-day deviations take the observed distribution (what a battery trades);
    # per-day max-min is not guaranteed (the hours' order within a day stays the model's).
    o, m, k = dev(p, "observed"), dev(p, "model"), dev(c, "calibrated")
    assert m.std() < 0.35 * o.std() and abs(k.std() - o.std()) < 0.10 * o.std()


def test_daily_shape_mapping_fits_only_complete_days_and_applies_only_to_them(pairs):
    p = full_days(pairs)
    gap = p.filter(pl.int_range(pl.len()) != 30)                          # one hour removed (e.g. masked)
    art = cal.fit("daily_shape_mapping", gap, DCFG, "DE_LU", [2023])
    assert art["params"]["all"]["days"] == p.height // 24 - 1            # the day with a gap is left out
    with pytest.raises(ValueError, match="complete UTC days"):
        cal.apply(art, gap.select("interval_start_utc", "model"))


def test_score_window_is_pre_registered_and_never_crosses_years():
    """ADR-E10 option (a): 2025 is judged on its hourly-priced days only (DE_LU day-ahead is
    15-minute from 2025-10-01); the naive forecast is the previous year's same calendar period."""
    cfg = {"score_windows": {2025: {"first_local_date": date(2025, 1, 1), "last_local_date": date(2025, 9, 30)}}}
    assert cal.score_window(cfg, 2025) == (date(2025, 1, 1), date(2025, 9, 30))
    assert cal.score_window(cfg, 2024) is None                      # full year
    assert cal.previous_period(date(2025, 1, 1), date(2025, 9, 30)) == (date(2024, 1, 1), date(2024, 9, 30))
    bad = {"score_windows": {2025: {"first_local_date": date(2024, 12, 1), "last_local_date": date(2025, 9, 30)}}}
    with pytest.raises(ValueError, match="inside 2025"):
        cal.score_window(bad, 2025)
    rev = {"score_windows": {2025: {"first_local_date": "2025-09-30", "last_local_date": "2025-01-01"}}}
    with pytest.raises(ValueError, match="inside 2025"):
        cal.score_window(rev, 2025)
    with pytest.raises(ValueError, match="no previous-year day"):
        cal.previous_period(date(2024, 2, 29), date(2024, 3, 31))     # a leap day has no 2023 twin


# ---------------------------------------------------------------------------------------------
# lt-cal-2 system-state candidates, on the REAL 2023 hindcast (model prices + model state at DE00AC,
# written by the Atlas benchmark run, lt-export-2) against REAL observed DE_LU prices.

def _lake_file(asset_dir: str, key: str):
    from conftest import REPO
    from atlas_pipelines.core.hashing import sha256_file

    files = sorted((REPO / "lake/silver" / asset_dir / f"date={key}").glob("attempt=*/part-0.parquet"))
    if not files or len({sha256_file(f) for f in files}) != 1:
        pytest.skip(f"{asset_dir}: real lt-export-2 output is local-only (absent or ambiguous)")
    return files[0]


@pytest.fixture(scope="module")
def state_pairs():
    """Jan-Jun 2023 DE_LU: real model price + model state vs real observed price (complete days)."""
    model = pl.read_parquet(_lake_file("lt_model_prices__atlas_hist_year_2023", "2023-01-01")).filter(pl.col("bus") == "DE00AC")
    state = pl.read_parquet(_lake_file("lt_model_state__atlas_hist_year_2023", "2023-01-01")).filter(pl.col("bus") == "DE00AC")
    obs = observed("DE_LU", date(2023, 1, 2), 180).filter(pl.col("interval_minutes") == 60)
    df = (obs.select("interval_start_utc", pl.col("price").alias("observed"))
          .join(model.select("interval_start_utc", pl.col("price").alias("model")), on="interval_start_utc")
          .join(state.select("interval_start_utc", *cal.STATE_INPUTS), on="interval_start_utc")
          .sort("interval_start_utc"))
    return full_days(df)


SCFG = {"calibration_version": "test", "seasons": {"all": list(range(1, 13))}, "min_fit_hours_per_season": 100,
        "candidates": {"regression_system_state": {}, "daily_shape_state": {"knots": 201},
                       "scarcity_adder": {"knots": 201, "surplus_threshold_gw": 0.1, "surplus_bins": 5,
                                          "margin_bins": 10, "min_bin_hours": 50},
                       "daily_shape_state_adder": {"knots": 201, "surplus_threshold_gw": 0.1, "surplus_bins": 5,
                                                   "margin_bins": 10, "min_bin_hours": 50}}}


def test_state_methods_refuse_missing_or_bad_state(state_pairs):
    with pytest.raises(ValueError, match="need columns"):
        cal.fit("regression_system_state", state_pairs.drop("storage_soc_frac"), SCFG, "DE_LU", [2023])
    hole = state_pairs.with_columns(pl.when(pl.int_range(pl.len()) == 7).then(None)
                                    .otherwise(pl.col("residual_load_mw")).alias("residual_load_mw"))
    with pytest.raises(ValueError, match="never filled"):
        cal.fit("daily_shape_state", hole, SCFG, "DE_LU", [2023])
    art = cal.fit("regression_system_state", state_pairs, SCFG, "DE_LU", [2023])
    with pytest.raises(ValueError, match="need columns"):           # applying also needs the state
        cal.apply(art, state_pairs.select("interval_start_utc", "model"))


def test_regression_refuses_a_constant_feature(state_pairs):
    flat = state_pairs.with_columns(pl.lit(0.5).alias("storage_soc_frac"))   # collinear with the intercept
    with pytest.raises(ValueError, match="rank"):
        cal.fit("regression_system_state", flat, SCFG, "DE_LU", [2023])


def test_regression_is_unbiased_in_sample(state_pairs):
    art = cal.fit("regression_system_state", state_pairs, SCFG, "DE_LU", [2023])
    c = cal.apply(art, state_pairs.drop("observed"))
    assert abs(float((c["calibrated"] - state_pairs["observed"]).mean())) < 1e-6    # OLS with intercept


def test_daily_shape_state_keeps_the_mapped_daily_level(state_pairs):
    """Within-day terms are deviations (sum to zero per day), so each day's mean is the level map."""
    art = cal.fit("daily_shape_state", state_pairs, SCFG, "DE_LU", [2023])
    c = cal.apply(art, state_pairs.drop("observed"))
    day = pl.col("interval_start_utc").dt.date()
    means = c.group_by(day.alias("d")).agg(pl.col("calibrated").mean(), pl.col("model").mean()).sort("d")
    mapped = cal._qm_apply(means["model"].to_numpy(), art["params"]["all"]["level"])
    assert np.allclose(means["calibrated"].to_numpy(), mapped, atol=1e-9)


@pytest.mark.parametrize("method", ["scarcity_adder", "daily_shape_state_adder"])
def test_adder_removes_the_in_sample_mean_residual_of_every_bin(state_pairs, method):
    art = cal.fit(method, state_pairs, SCFG, "DE_LU", [2023])
    p = art["params"]["all"]["adder"]
    c = cal.apply(art, state_pairs.drop("observed"))
    f = cal.state_features(state_pairs)
    resid = (state_pairs["observed"] - c["calibrated"]).to_numpy()
    curt, spare = f["curt_gw"].to_numpy(), f["spare_frac"].to_numpy()
    surplus = curt > p["surplus_threshold_gw"]
    for name, sel, x in (("surplus", surplus, curt), ("margin", ~surplus, spare)):
        if not p[name]["adders"]:
            continue
        idx = np.searchsorted(p[name]["edges"], x[sel], side="right")
        for b in set(idx.tolist()):
            assert abs(resid[sel][idx == b].mean()) < 1e-6


def test_lt_cal_1_artefacts_still_apply(pairs):
    art = cal.fit("daily_shape_mapping", full_days(pairs), DCFG, "DE_LU", [2023])
    art["code_version"] = "lt-calibrate-1"                     # as stored by lt-cal-1
    assert cal.apply(art, full_days(pairs).select("interval_start_utc", "model")).height == full_days(pairs).height
    art["code_version"] = "lt-calibrate-0"
    with pytest.raises(ValueError, match="code_version"):
        cal.apply(art, full_days(pairs).select("interval_start_utc", "model"))


LCFG = {**SCFG, "candidates": {**SCFG["candidates"],
        "state_adder_raw_level": {"surplus_threshold_gw": 0.1, "surplus_bins": 5, "margin_bins": 10, "min_bin_hours": 50},
        "state_adder_linear_level": {"surplus_threshold_gw": 0.1, "surplus_bins": 5, "margin_bins": 10, "min_bin_hours": 50}}}


def _day_means(c: pl.DataFrame) -> np.ndarray:
    day = pl.col("interval_start_utc").dt.date()
    return c.group_by(day.alias("d")).agg(pl.col("calibrated").mean()).sort("d")["calibrated"].to_numpy()


def test_level_methods_follow_a_year_wide_shift_of_the_model_level(state_pairs):
    """ADR-E12: a cheaper year (real 2023 model prices shifted down 30 EUR/MWh, same system state) moves
    the raw-level calibration down exactly 30 and the linear one by slope x 30. The lt-cal-2 quantile
    level map is not bound to that: its shift depends on where the days fall in the 2023 range."""
    x = state_pairs.drop("observed")
    cheap = x.with_columns(pl.col("model") - 30.0)
    for method in ("state_adder_raw_level", "state_adder_linear_level"):
        art = cal.fit(method, state_pairs, LCFG, "DE_LU", [2023])
        shift = _day_means(cal.apply(art, cheap)) - _day_means(cal.apply(art, x))
        lv = art["params"]["all"]["level"]
        want = -30.0 if lv["kind"] == "raw" else -30.0 * lv["slope"]
        assert np.allclose(shift, want, atol=1e-9), method
    qm = cal.fit("daily_shape_state_adder", state_pairs, LCFG, "DE_LU", [2023])
    qshift = _day_means(cal.apply(qm, cheap)) - _day_means(cal.apply(qm, x))
    assert qshift.std() > 1.0                       # day-dependent: the 2023-range anchoring being fixed


def test_raw_level_keeps_the_model_daily_mean_plus_the_adder(state_pairs):
    art = cal.fit("state_adder_raw_level", state_pairs, LCFG, "DE_LU", [2023])
    nobin = {**art, "params": {k: {**p, "adder": {**p["adder"], "surplus": {**p["adder"]["surplus"], "adders": []},
                                                   "margin": {**p["adder"]["margin"], "adders": []}}}
                                for k, p in art["params"].items()}}
    c = cal.apply(nobin, state_pairs.drop("observed"))            # adder off: level + zero-mean deviations
    day = pl.col("interval_start_utc").dt.date()
    m = c.group_by(day.alias("d")).agg(pl.col("calibrated").mean(), pl.col("model").mean()).sort("d")
    assert np.allclose(m["calibrated"].to_numpy(), m["model"].to_numpy(), atol=1e-9)


@pytest.mark.parametrize("method", ["state_adder_raw_level", "state_adder_linear_level"])
def test_level_methods_adder_removes_in_sample_bin_means(state_pairs, method):
    art = cal.fit(method, state_pairs, LCFG, "DE_LU", [2023])
    p = art["params"]["all"]["adder"]
    c = cal.apply(art, state_pairs.drop("observed"))
    f = cal.state_features(state_pairs)
    resid = (state_pairs["observed"] - c["calibrated"]).to_numpy()
    curt, spare = f["curt_gw"].to_numpy(), f["spare_frac"].to_numpy()
    surplus = curt > p["surplus_threshold_gw"]
    for name, sel, xv in (("surplus", surplus, curt), ("margin", ~surplus, spare)):
        if p[name]["adders"]:
            idx = np.searchsorted(p[name]["edges"], xv[sel], side="right")
            for b in set(idx.tolist()):
                assert abs(resid[sel][idx == b].mean()) < 1e-6


def test_daily_means_weight_by_minutes_on_real_15_minute_and_dst_days():
    # Real DE_LU prices: 2025-10-01 (96 quarter-hours) and the 25-hour fall-back day 2025-10-26 (100).
    obs = observed("DE_LU", date(2025, 10, 1), 1, any_attempt=True)
    dst = observed("DE_LU", date(2025, 10, 26), 1, any_attempt=True)
    both = pl.concat([obs, dst], how="diagonal_relaxed").filter(pl.col("local_date").is_in([date(2025, 10, 1), date(2025, 10, 26)]))
    d = cal.daily_means(both, "price", "interval_minutes")
    assert d["covered_min"].to_list() == [24 * 60, 25 * 60]
    for day, row in zip((date(2025, 10, 1), date(2025, 10, 26)), d.iter_rows(named=True)):
        sub = both.filter(pl.col("local_date") == day)
        assert row["price"] == pytest.approx(float(sub["price"].mean()))      # equal 15-min weights
    # A missing quarter-hour shows as fewer covered minutes (the level check then drops the day).
    gap = cal.daily_means(both.filter(pl.col("interval_start_utc") != both["interval_start_utc"][5]), "price", "interval_minutes")
    assert gap["covered_min"][0] == 24 * 60 - 15
