"""D4: LightGBM quantile model (ADR-D04) on hand-made series (test inputs, not market data).

Series as in test_lear.py plus a weekday x hour effect a linear-in-lags model can't express (a
weekend evening dip). Proves: the model learns it (beats persistence clearly); quantiles never cross
after sorting and the raw crossing rate is reported; the 90% band covers most actuals; the same seed
gives byte-identical forecasts and a different seed gives different ones (seeds matter, so backtests
run several); missing feature values are passed as missing, never filled; too little data fails.
"""

import io
from datetime import date, timedelta

import numpy as np
import polars as pl
import pytest

from atlas_pipelines.forecast.base import LagModel
from atlas_pipelines.forecast.models.lgbm_q import LGBMQuantile, matrix
from test_lear import SHAPE, frame


def series(n_days=200, seed=0):
    rng = np.random.default_rng(seed)
    start = date(2024, 1, 1)
    days = {start - timedelta(days=k): SHAPE.copy() for k in range(1, 8)}
    for i in range(n_days):
        d = start + timedelta(days=i)
        prev = days[d - timedelta(days=1)]
        dip = np.where((np.arange(24) >= 17) & (np.arange(24) <= 20), -40.0, 0.0) if d.weekday() >= 5 else 0.0
        days[d] = 0.6 * prev + 0.4 * SHAPE + (20.0 if d.weekday() < 5 else 0.0) + dip + rng.normal(0, 2.0, 24)
    return days


def with_calendar(f, d):
    return f.with_columns(pl.lit(d.month).alias("month"), pl.lit(d.weekday() >= 5).alias("is_weekend"),
                          pl.lit(False).alias("is_public_holiday"), pl.lit(False).alias("is_special_day"),
                          pl.lit("none").alias("dst_transition"), pl.int_range(1, 25).alias("interval_of_day"))


def data(n_train=170, n_test=25):
    days = series(n_train + n_test)
    mk = lambda i: with_calendar(frame(days, date(2024, 1, 1) + timedelta(days=i)), date(2024, 1, 1) + timedelta(days=i))  # noqa: E731
    return pl.concat([mk(i) for i in range(n_train)]), [mk(i) for i in range(n_train, n_train + n_test)]


def test_learns_nonlinear_pattern_with_sorted_quantiles_and_coverage():
    train, tests = data()
    m, naive = LGBMQuantile(seed=0, rounds=200).fit(train), LagModel("naive_persistence", "price_d1").fit(train)
    mae_m, mae_n, cover = [], [], []
    for f in tests:
        a = f["price"].to_numpy()
        fc = m.predict(f.drop("price"))
        assert (np.diff(fc.values, axis=1) >= 0).all() and 0.0 <= fc.crossing_rate_raw <= 1.0
        mae_m.append(np.abs(fc.median - a).mean())
        mae_n.append(np.abs(naive.predict(f.drop("price")).median - a).mean())
        cover.append(np.mean((a >= fc.q(0.05)) & (a <= fc.q(0.95))))
    assert np.mean(mae_m) < 0.5 * np.mean(mae_n)
    assert np.mean(cover) > 0.7


def test_same_seed_identical_bytes_other_seed_differs():
    train, tests = data(n_train=120, n_test=1)
    f = tests[0].drop("price")

    def run(seed):
        buf = io.BytesIO()
        pl.DataFrame(LGBMQuantile(seed=seed, rounds=60).fit(train).predict(f).values).write_parquet(buf)
        return buf.getvalue()
    assert run(1) == run(1) and run(1) != run(2)


def test_missing_values_stay_missing_and_too_little_data_fails():
    train, tests = data(n_train=120, n_test=1)
    X = matrix(tests[0].drop("price"))
    assert np.isnan(X[:, -1]).all()     # load_fc_mw absent -> NaN (LightGBM's missing branch), never 0
    with pytest.raises(ValueError, match="too few"):
        LGBMQuantile(rounds=10).fit(train.head(100))
