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
