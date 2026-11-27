"""D2: the walk-forward runner on hand-made days (test inputs, not market data). No network.

Prices follow a known shape so results are checkable: every day has the same hourly profile, and
odd days are shifted up by 30. Persistence (D-1) is then always 30 off (except on equal-parity
pairs, which never happen consecutively), weekday_lag7 is off by 30 exactly when D-7 has the other
parity. Proves:
  - models are fitted only on days strictly before the forecast day, retrained every 7 days;
  - each model's median goes through the Phase C harness: capture ratio <= 1 for every model, and a
    model that forecasts the actual exactly earns exactly perfect foresight (capture 1);
  - the scorecard carries money, accuracy and DM columns; DM says the exact model beats persistence;
  - a day without data is skipped and listed, never filled.
"""

from datetime import date, datetime, timedelta, timezone

import numpy as np
import polars as pl
import pytest

from atlas_pipelines.core.markets import load_registry
from atlas_pipelines.defs.sim_entsoe import representative_specs
from atlas_pipelines.forecast.base import LagModel, PriceModel, QuantileForecast, naive_models
from atlas_pipelines.forecast.folds import Fold
from atlas_pipelines.forecast.walkforward import run_fold, scorecard
from conftest import REPO

M = load_registry(REPO / "config" / "markets")["entsoe"]
SPECS = representative_specs()
SHAPE = np.array([40, 35, 30, 30, 35, 50, 80, 110, 100, 80, 60, 50, 45, 50, 60, 80, 120, 160, 150, 120, 90, 70, 55, 45], float)


def prices_for(d: date) -> np.ndarray:
    return SHAPE + (30.0 if d.toordinal() % 2 else 0.0)


def day_data_factory(missing=(), seen=None):
    def day_data(d: date):
        if seen is not None:
            seen.append(d)
        if d in missing:
            return None
        iv = M.intervals("DAM", d)
        starts = [i.start_utc for i in iv]
        hours = [s.astimezone(M.tz).hour for s in starts]
        p = prices_for(d)
        actual = pl.DataFrame({"market": "ENTSOE_DAM", "zone": "DE_LU", "currency": "EUR", "local_date": d,
                               "interval_start_utc": starts, "interval_minutes": 60, "price": [p[h] for h in hours]}
                              ).with_columns(pl.col("interval_minutes").cast(pl.Int16))
        feats = pl.DataFrame({"interval_start_utc": starts, "local_hour": hours,
                              "price_d1": [prices_for(d - timedelta(days=1))[h] for h in hours],
                              "price_d7": [prices_for(d - timedelta(days=7))[h] for h in hours]})
        return feats, actual, {d.isoformat(): f"h{d}"}
    return day_data


class Oracle(PriceModel):
    """Knows the hand-made rule (test-only): forecasts the actual exactly. Records its fit dates."""
    model_id = "oracle"

    def __init__(self):
        self.fit_last_days = []

    def fit(self, train):
        self.fit_last_days.append(train["interval_start_utc"].max())
        return self

    def predict(self, features, quantiles=None):
        d = features["interval_start_utc"][0].astimezone(M.tz).date()
        p = np.array([prices_for(d)[h] for h in features["local_hour"].to_list()])
        return QuantileForecast(features["interval_start_utc"].to_list(), np.repeat(p[:, None], 7, axis=1))


FOLD = Fold("f1", date(2024, 1, 15), date(2024, 2, 3), date(2023, 11, 20), date(2024, 1, 14))   # winter, no DST


def test_walk_forward_money_metrics_and_training_cutoff():
    oracle = Oracle()
    res = run_fold([*naive_models(), oracle], FOLD, day_data_factory(), SPECS, M, "DE_LU", train_days=28)
    assert res.skipped == []
    assert all(t < datetime.combine(d, datetime.min.time(), M.tz).astimezone(timezone.utc)
               for t, d in zip(oracle.fit_last_days, [FOLD.test_first + timedelta(days=7 * k) for k in range(3)]))
    assert len(oracle.fit_last_days) == 3                     # days 0, 7, 14 of a 20-day fold
    card = scorecard(res, {s.spec_id: s.power_mw for s in SPECS}, reference="naive_persistence")
    by = {r["model_id"]: r for r in card.iter_rows(named=True)}
    assert by["oracle"]["capture_2h"] == pytest.approx(1.0) and by["oracle"]["mae"] == 0.0
    assert by["naive_persistence"]["mae"] == pytest.approx(30.0)
    for r in by.values():
        assert r["capture_1h"] <= 1 + 1e-9 and r["capture_4h"] <= 1 + 1e-9
    assert by["oracle"]["dm_mae_p_better"] < 0.001 and by["oracle"]["uplift_eur_mw_yr_2h"] >= 0
    assert set(res.eval_daily["model_id"]) == {"naive_persistence", "naive_weekday_lag7", "oracle"}


def test_missing_day_is_skipped_and_listed():
    gap = date(2024, 1, 20)
    res = run_fold([LagModel("naive_persistence", "price_d1")], FOLD, day_data_factory(missing={gap}), SPECS, M, "DE_LU",
                   train_days=14)
    assert any(s.startswith(str(gap)) for s in res.skipped)
    assert gap not in res.eval_daily["local_date"].to_list()


def test_training_never_reads_the_forecast_day_or_later():
    seen = []
    run_fold([LagModel("naive_persistence", "price_d1")], Fold("f", date(2024, 1, 15), date(2024, 1, 15),
             date(2024, 1, 1), date(2024, 1, 14)), day_data_factory(seen=seen), SPECS, M, "DE_LU", train_days=10)
    # first read is the forecast day itself (its features); every training read is strictly earlier
    assert seen[0] == date(2024, 1, 15) and all(d < date(2024, 1, 15) for d in seen[1:])


def test_naive_median_is_exactly_the_lagged_price_whatever_the_training_window():
    """Regression test: the persistence median must be D-1's price, not D-1's price plus a learned bias
    (found when the same naive model earned different money in runs with different training windows)."""
    dd = day_data_factory()
    feats, _, _ = dd(date(2024, 2, 1))
    for window in (15, 29):     # odd windows: +30/-30 errors are unbalanced, so a median-error shift would show
        from atlas_pipelines.forecast.walkforward import training_rows
        m = LagModel("naive_persistence", "price_d1").fit(training_rows(dd, date(2024, 2, 1) - timedelta(days=window), date(2024, 1, 31)))
        assert np.array_equal(m.predict(feats).median, feats.sort("interval_start_utc")["price_d1"].to_numpy())
