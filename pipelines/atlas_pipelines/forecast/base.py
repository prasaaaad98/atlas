"""The model interface every Phase D forecaster implements (PHASE_D_PLAN.md §4; D2).

Why it exists: naive baselines, LEAR, LightGBM and any optional model are judged on one protocol,
so they share one contract:
    fit(train)                     -> the model, trained on feature rows with the target `price`
    predict(features, quantiles)   -> QuantileForecast for one delivery day
A point model (naive, LEAR) gets its ranges from EmpiricalRanges: quantiles of its own past errors
per interval-of-day block, learned only from the training rows it was given (no test data).
Who calls it: forecast/walkforward.py, models in forecast/models/, tests.
Invariants: quantile levels are QUANTILES (sorted); after `sorted_quantiles` they never cross; the
crossing rate before sorting is kept so it can be reported (ADR-D04).
"""

from __future__ import annotations

from dataclasses import dataclass, field

import numpy as np
import polars as pl

QUANTILES = (0.05, 0.1, 0.25, 0.5, 0.75, 0.9, 0.95)


@dataclass(frozen=True)
class QuantileForecast:
    """values[i, j] = quantile QUANTILES[j] for interval i (rows in interval_start_utc order)."""
    interval_start_utc: list
    values: np.ndarray
    quantiles: tuple = QUANTILES
    crossing_rate_raw: float = 0.0     # share of intervals whose raw quantiles were not monotone

    @property
    def median(self) -> np.ndarray:
        return self.values[:, self.quantiles.index(0.5)]

    def q(self, level: float) -> np.ndarray:
        return self.values[:, self.quantiles.index(level)]


def sorted_quantiles(raw: np.ndarray) -> tuple[np.ndarray, float]:
    """Sort each interval's quantiles (they can never cross afterwards); return the raw crossing rate."""
    raw = np.asarray(raw, dtype=float)
    crossing = float(np.mean(np.any(np.diff(raw, axis=1) < 0, axis=1))) if raw.size else 0.0
    return np.sort(raw, axis=1), crossing


class PriceModel:
    """Base class. `model_id` names the forecaster (`model:<model_id>` in sim results)."""
    model_id = "base"
    point_feature: str | None = None     # set by simple point models

    def fit(self, train: pl.DataFrame) -> "PriceModel":
        return self

    def predict(self, features: pl.DataFrame, quantiles=QUANTILES) -> QuantileForecast:
        raise NotImplementedError


@dataclass
class EmpiricalRanges:
    """Ranges for a point model: per block of the day (hour, or the hour a quarter-hour falls in),
    the empirical quantiles of (actual - point forecast) over the training rows, re-centred on the
    median error so the forecast median stays exactly the point forecast."""
    quantiles: tuple = QUANTILES
    by_hour: dict = field(default_factory=dict)
    overall: np.ndarray | None = None

    def fit(self, train: pl.DataFrame, point: np.ndarray) -> "EmpiricalRanges":
        err = train["price"].to_numpy() - point
        ok = np.isfinite(err)
        hours = train["local_hour"].to_numpy()
        if ok.sum() == 0:
            self.overall, self.by_hour = np.zeros(len(self.quantiles)), {}
            return self
        self.overall = np.quantile(err[ok], self.quantiles)
        self.by_hour = {int(h): np.quantile(err[ok & (hours == h)], self.quantiles)
                        for h in np.unique(hours[ok]) if (ok & (hours == h)).sum() >= 10}
        return self

    def apply(self, features: pl.DataFrame, point: np.ndarray) -> QuantileForecast:
        hours = features["local_hour"].to_list()
        offsets = np.array([self.by_hour.get(int(h), self.overall) for h in hours])
        # Ranges are built AROUND the point forecast: offsets are re-centred so the median offset is 0 and
        # the median IS the model's point forecast. (A first version kept the median error as a shift, so
        # "persistence" became yesterday's price plus a learned bias that moved with the training window.)
        offsets = offsets - offsets[:, [list(self.quantiles).index(0.5)]]
        raw = point[:, None] + offsets
        vals, crossing = sorted_quantiles(raw)
        return QuantileForecast(features["interval_start_utc"].to_list(), vals, self.quantiles, crossing)


class LagModel(PriceModel):
    """Naive baselines on the feature frame: the median is a lagged price column (Phase C's
    persistence = price_d1, weekday_lag7 = price_d7), ranges from EmpiricalRanges."""

    def __init__(self, model_id: str, column: str):
        self.model_id, self.point_feature = model_id, column
        self.ranges = EmpiricalRanges()

    def fit(self, train: pl.DataFrame) -> "LagModel":
        self.ranges = EmpiricalRanges().fit(train, train[self.point_feature].cast(pl.Float64).fill_null(np.nan).to_numpy())
        return self

    def predict(self, features: pl.DataFrame, quantiles=QUANTILES) -> QuantileForecast:
        point = features[self.point_feature].cast(pl.Float64).fill_null(np.nan).to_numpy()
        if np.isnan(point).any():
            raise ValueError(f"{self.model_id}: {self.point_feature} missing for some intervals")
        return self.ranges.apply(features, point)


def naive_models() -> list[PriceModel]:
    return [LagModel("naive_persistence", "price_d1"), LagModel("naive_weekday_lag7", "price_d7")]
