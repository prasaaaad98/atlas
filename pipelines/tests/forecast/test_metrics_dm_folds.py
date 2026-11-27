"""D2: metrics, Diebold-Mariano and folds on hand-made forecasts with known values (test inputs, not data).

Worked example: actual [10, 20, 30, 40], median [12, 18, 33, 40] -> errors [2, -2, 3, 0]:
MAE 1.75; RMSE sqrt(17/4); pinball(0.5) = MAE / 2; the top-10% (k = 1) interval is 40 (error 0),
the bottom one is 10 (error 2); quantiles = median + [-10, -5, -1, 0, 1, 5, 10]: the 50% band holds
|e| <= 1 (one interval of four), the 90% band all four; within-day ranks match exactly (rho = 1).
"""

from datetime import date

import numpy as np
import pytest

from atlas_pipelines.forecast.base import QUANTILES, QuantileForecast, sorted_quantiles
from atlas_pipelines.forecast.dm_test import dm_test
from atlas_pipelines.forecast.folds import make_folds
from atlas_pipelines.forecast.metrics import day_metrics, pinball

A = np.array([10.0, 20.0, 30.0, 40.0])
MED = np.array([12.0, 18.0, 33.0, 40.0])
OFF = np.array([-10, -5, -1, 0, 1, 5, 10], dtype=float)


def fc(med=MED, off=OFF, crossing=0.0):
    return QuantileForecast(list(range(len(med))), med[:, None] + off[None, :], QUANTILES, crossing)


def test_point_and_range_metrics_by_hand():
    m = day_metrics(A, fc())
    assert m["mae"] == pytest.approx(1.75) and m["rmse"] == pytest.approx(np.sqrt(17 / 4))
    assert m["pinball_q50"] == pytest.approx(0.875)
    assert (m["mae_top10"], m["mae_bottom10"]) == (pytest.approx(0.0), pytest.approx(2.0))
    assert (m["coverage50"], m["coverage90"]) == (0.25, 1.0)
    assert m["rank_corr"] == pytest.approx(1.0)
    smape = np.mean(2 * np.abs(MED - A) / (np.abs(A) + np.abs(MED)))
    assert m["smape"] == pytest.approx(smape)
    assert m["crps"] == pytest.approx(2 * np.mean([pinball(A, MED + o, q) for o, q in zip(OFF, QUANTILES)]))


def test_pinball_penalises_the_right_side():
    assert pinball(np.array([10.0]), np.array([8.0]), 0.9) == pytest.approx(1.8)    # under-forecast at q90
    assert pinball(np.array([10.0]), np.array([12.0]), 0.9) == pytest.approx(0.2)   # over-forecast at q90


def test_crossing_rate_is_measured_before_sorting():
    raw = np.array([[1, 2, 3, 4, 5, 6, 7], [1, 3, 2, 4, 5, 6, 7], [7, 6, 5, 4, 3, 2, 1], [0, 0, 0, 0, 0, 0, 0]], dtype=float)
    vals, rate = sorted_quantiles(raw)
    assert rate == pytest.approx(0.5) and (np.diff(vals, axis=1) >= 0).all()


def test_sMAPE_is_zero_where_both_are_zero():
    m = day_metrics(np.array([0.0, 10.0]), fc(np.array([0.0, 10.0])))
    assert m["smape"] == 0.0 and m["mae"] == 0.0


def test_dm_identical_losses_and_clear_winner():
    rng = np.random.default_rng(0)
    base = rng.normal(10, 2, 200)
    same = dm_test(base, base)
    assert same["p_two_sided"] == 1.0 and same["dm"] == 0.0
    better = base - 1 + rng.normal(0, 0.5, 200)
    r = dm_test(better, base)
    assert r["dm"] < 0 and r["p_a_better"] < 0.001 and r["days"] == 200
    assert dm_test(base, better)["p_a_better"] > 0.999


def test_dm_statistic_matches_the_formula():
    d = np.array([-1.0, -2.0, 0.5, -1.5, -0.5, -1.0])
    T = len(d)
    expected = d.mean() / np.sqrt(np.var(d) / T) * np.sqrt((T - 1) / T)   # HLN correction, h = 1
    assert dm_test(d, np.zeros(T))["dm"] == pytest.approx(expected)
    assert np.isnan(dm_test([1.0, 2.0], [1.0, 1.0])["dm"])                 # too few days


def test_folds_cover_the_test_period_contiguously():
    folds = make_folds(date(2025, 1, 1), date(2025, 12, 31), 4)
    days = [d for f in folds for d in f.days()]
    assert len(days) == 365 and len(set(days)) == 365 and days == sorted(days)
    assert [len(f.days()) for f in folds] == [92, 91, 91, 91]
    assert all(f.validation_last < f.test_first for f in folds)
    with pytest.raises(ValueError):
        make_folds(date(2025, 1, 2), date(2025, 1, 1), 2)
