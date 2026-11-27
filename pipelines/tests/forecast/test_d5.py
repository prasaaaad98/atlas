"""D5: conformal recalibration (CQR) and the quantile-aware dispatch rule, on hand-made data (test inputs).

Proves:
  - the conformal adjustment is the ceil((n+1)(1-alpha))-th smallest score (worked example);
  - CQR repairs a base model whose bands are far too narrow (noise sd 5, bands +-1): 90% and 50%
    coverage on unseen days land near nominal, while the median is exactly the base model's;
  - too little calibration data fails rather than guessing;
  - the IQR dispatch rule runs as a separate forecaster variant (`<model>+iqr`): with zero forecast
    uncertainty it trades exactly like the median rule, with wide uncertainty it trades less.
"""

from datetime import date, datetime, timedelta, timezone

import numpy as np
import polars as pl
import pytest

from atlas_pipelines.forecast.base import QUANTILES, PriceModel, QuantileForecast
from atlas_pipelines.forecast.models.cqr import CQR, conformal_adjustment
from atlas_pipelines.forecast.walkforward import run_fold
from test_walkforward import FOLD, M, SPECS, Oracle, day_data_factory

OFFSETS = np.array([-1.0, -0.8, -0.5, 0.0, 0.5, 0.8, 1.0])     # far too narrow for sd 5 noise


class Narrow(PriceModel):
    """Knows the true mean exactly (test-only) but reports bands of +-1 around it."""
    model_id = "narrow"

    def predict(self, features, quantiles=QUANTILES):
        mean = features["true_mean"].to_numpy()
        return QuantileForecast(features["interval_start_utc"].to_list(), mean[:, None] + OFFSETS[None, :])


def days(n, seed=0):
    rng = np.random.default_rng(seed)
    out = []
    for i in range(n):
        d = date(2024, 1, 1) + timedelta(days=i)
        t0 = datetime(d.year, d.month, d.day, tzinfo=timezone.utc)
        mean = 50 + 30 * np.sin(np.arange(24) / 24 * 2 * np.pi)
        out.append(pl.DataFrame({"delivery_date": [d] * 24, "interval_start_utc": [t0 + timedelta(hours=h) for h in range(24)],
                                 "local_hour": list(range(24)), "true_mean": mean, "price": mean + rng.normal(0, 5, 24)}))
    return out


def test_conformal_adjustment_worked_example():
    assert conformal_adjustment(np.arange(1, 11), 0.2) == 9.0        # ceil(11 * 0.8) = 9th smallest
    assert conformal_adjustment(np.arange(1, 11), 0.05) == float("inf")   # needs ceil(11 * 0.95) = 11 > 10


def test_cqr_repairs_too_narrow_bands_and_keeps_the_median():
    data = days(120)
    train, test = pl.concat(data[:100]), data[100:]
    model = CQR(Narrow(), calibration_days=40).fit(train)
    cov90, cov50, raw90 = [], [], []
    for f in test:
        y = f["price"].to_numpy()
        fc, base = model.predict(f.drop("price")), Narrow().predict(f.drop("price"))
        assert np.array_equal(fc.median, base.median)
        cov90.append(np.mean((y >= fc.q(0.05)) & (y <= fc.q(0.95))))
        cov50.append(np.mean((y >= fc.q(0.25)) & (y <= fc.q(0.75))))
        raw90.append(np.mean((y >= base.q(0.05)) & (y <= base.q(0.95))))
    assert np.mean(raw90) < 0.25
    assert 0.85 <= np.mean(cov90) <= 0.96 and 0.42 <= np.mean(cov50) <= 0.60


def test_too_few_calibration_days_fails():
    with pytest.raises(ValueError):
        CQR(Narrow(), calibration_days=40).fit(pl.concat(days(30)))


class WideLag(PriceModel):
    """Persistence median with bands of +-200 EUR/MWh (test-only): wider than any spread in these days."""
    model_id = "wide_lag"

    def predict(self, features, quantiles=QUANTILES):
        m = features["price_d1"].to_numpy()
        return QuantileForecast(features["interval_start_utc"].to_list(),
                                m[:, None] + np.array([-200, -150, -100, 0, 100, 150, 200.0])[None, :])


def test_iqr_dispatch_is_a_separate_variant_and_trades_less_with_wide_ranges():
    res = run_fold([WideLag(), Oracle()], FOLD, day_data_factory(), SPECS, M, "DE_LU", train_days=28,
                   dispatch=("median", "iqr"))
    s = res.sim_daily
    assert {"model:oracle+iqr", "model:wide_lag+iqr"} <= set(s["foresight"])
    disc = lambda f: s.filter(pl.col("foresight") == f)["energy_discharged_mwh"].sum()  # noqa: E731
    rev = lambda f: s.filter(pl.col("foresight") == f)["revenue"].sum()  # noqa: E731
    assert rev("model:oracle+iqr") == pytest.approx(rev("model:oracle"))       # zero uncertainty: same trades
    assert disc("model:wide_lag") > 0 and disc("model:wide_lag+iqr") < disc("model:wide_lag")   # hurdle 100: fewer
    assert {"oracle+iqr", "wide_lag+iqr"} <= set(res.eval_daily["model_id"])
