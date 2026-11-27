"""LEAR: Lasso-estimated autoregressive day-ahead price model, reimplemented (D3; ADR-D03).

Why it exists: LEAR (Lago, Marcjasz, De Schutter & Weron 2021) is the benchmark every Phase D model
must beat. Reimplemented with scikit-learn's LassoLarsIC (no epftoolbox code), from the feature
frames all Phase D models share, so it goes through the same availability gate.
Who calls it: forecast/walkforward.py via the backtest CLI, tests, `make demo-d3`.

Model (one per delivery-day slot = local clock time of an interval):
  inputs per day  the D-1, D-2, D-3 and D-7 price profiles as 24 hourly values each (the feature
                  frame's price_d1/d2/d3/d7 averaged per local hour), the day-ahead load forecast
                  profile for D (24 values, only when the test day and >= 90% of training days have
                  it), and 7 weekday dummies;
  transform       prices: asinh((x - median) / (MAD / 0.6745)) per column and window (the "invariant"
                  variance-stabilising transform used with LEAR); load: z-score; dummies as is;
  estimator       LassoLarsIC(criterion="aic") per slot; the forecast is the mean of the models
                  calibrated on the last 56, 84 and 1,092 days (windows shorten to the days available).
                  A window is fitted only when it has more days than inputs (103 here), so the 56- and
                  84-day windows are inactive and the long window carries the forecast. A first version
                  borrowed the long window's noise variance for the short ones; on real data it produced
                  forecasts up to ~700 EUR/MWh (DE_LU, March 2024): an unidentified regression
                  extrapolating through the asinh inverse (ADR-D03 addendum);
  ranges          empirical quantiles of the averaged model's in-sample errors over the last 84
                  training days, per local hour (optimistic: in-sample; D5 conformal calibration is
                  the honest version, and coverage is reported so the bias is visible).
Resolution: a slot is (local hour, minute) at the test day's resolution. A training day at a coarser
resolution gives each quarter-hour its hour's price (Phase C switch rule); at a finer resolution an
hour gets the mean of its quarter-hours. Profiles: a fall-back day's repeated hour is averaged; a
spring-forward day's missing hour takes the next hour's value (same rule as map_to_day). A training
day without a required input, or without that slot, is left out of that slot's fit; nothing is filled.
"""

from __future__ import annotations

import warnings

import numpy as np
import polars as pl
from sklearn.exceptions import ConvergenceWarning
from sklearn.linear_model import LassoLarsIC

from atlas_pipelines.forecast.base import QUANTILES, EmpiricalRanges, PriceModel, QuantileForecast

WINDOWS = (56, 84, 1092)
LAGS = ("price_d1", "price_d2", "price_d3", "price_d7")
MAD_SCALE = 0.6745
LOAD_SHARE = 0.9


def hourly_profile(day: pl.DataFrame, column: str) -> np.ndarray | None:
    """24 values by local hour; None if any needed value is missing."""
    col = pl.col(column).cast(pl.Float64)
    g = day.group_by("local_hour").agg(col.mean().alias("v"), col.null_count().alias("nulls")).sort("local_hour")
    if g["nulls"].sum() > 0:
        return None        # a present hour with a missing value is missing input: never filled
    by = dict(zip(g["local_hour"].to_list(), g["v"].to_list()))
    out = []
    for h in range(24):
        v = by.get(h)
        if v is None:      # hour absent from the day (spring-forward gap): the next hour present
            v = next((by[k] for k in range(h + 1, 24) if k in by), None)
        if v is None or not np.isfinite(v):
            return None
        out.append(v)
    return np.array(out, dtype=float)


def slot_targets(day: pl.DataFrame, minutes: int) -> dict[tuple[int, int], float]:
    """The day's prices by (local hour, minute) at the requested resolution."""
    d = day.select("local_hour", "local_minute", "interval_minutes", "price")
    native = int(d["interval_minutes"][0])
    if native == minutes:
        g = d.group_by("local_hour", "local_minute").agg(pl.col("price").mean())
        return {(h, m): p for h, m, p in g.iter_rows()}
    hourly = d.group_by("local_hour").agg(pl.col("price").mean())
    by_hour = dict(hourly.iter_rows())
    if native > minutes:   # hourly training day, quarter-hour slots: repeat the hour (switch rule)
        return {(h, m): p for h, p in by_hour.items() for m in range(0, 60, minutes)}
    return {(h, 0): p for h, p in by_hour.items()}   # finer training day, hourly slots: hour mean


class _Scaler:
    def __init__(self, x: np.ndarray, kinds: list[str]):
        self.kinds = kinds
        self.center = np.where(np.array(kinds) == "price", np.median(x, axis=0), x.mean(axis=0))
        mad = np.median(np.abs(x - np.median(x, axis=0)), axis=0) / MAD_SCALE
        std = x.std(axis=0)
        self.scale = np.where(np.array(kinds) == "price", mad, std)
        self.scale = np.where(self.scale > 1e-9, self.scale, 1.0)

    def __call__(self, x: np.ndarray) -> np.ndarray:
        z = (x - self.center) / self.scale
        price = np.array(self.kinds) == "price"
        z[:, price] = np.arcsinh(z[:, price])
        dummy = np.array(self.kinds) == "dummy"
        z[:, dummy] = x[:, dummy]
        return z


class LEAR(PriceModel):
    model_id = "lear"

    def __init__(self, windows=WINDOWS):
        self.windows = tuple(windows)
        self.days: list[tuple] = []        # (date, x_full, frame) for each usable training day
        self.ranges = EmpiricalRanges()
        self.use_load = False

    def _day_vector(self, day: pl.DataFrame, use_load: bool) -> np.ndarray | None:
        parts = []
        for c in LAGS:
            p = hourly_profile(day, c)
            if p is None:
                return None
            parts.append(p)
        if use_load:
            p = hourly_profile(day, "load_fc_mw")
            if p is None:
                return None
            parts.append(p)
        wd = np.zeros(7)
        wd[int(day["weekday"][0])] = 1.0
        return np.concatenate(parts + [wd])

    def _kinds(self) -> list[str]:
        return ["price"] * 96 + (["load"] * 24 if self.use_load else []) + ["dummy"] * 7

    def fit(self, train: pl.DataFrame) -> "LEAR":
        frames = sorted(train.partition_by("delivery_date", as_dict=True).items(), key=lambda kv: kv[0][0])
        with_load = sum(1 for _, f in frames if f["load_fc_mw"].null_count() == 0) if "load_fc_mw" in train.columns else 0
        self.use_load = bool(frames) and with_load / len(frames) >= LOAD_SHARE
        self.days = []
        for (d,), f in frames:
            x = self._day_vector(f, self.use_load)
            if x is not None and f["price"].null_count() == 0:
                self.days.append((d, x, f))
        self._cache = {}
        self._ranges_key = None
        return self

    def _fit_slot(self, slot, minutes: int, window_days: list[tuple]):
        xs, ys = [], []
        for _, x, f in window_days:
            y = slot_targets(f, minutes).get(slot)
            if y is not None and np.isfinite(y):
                xs.append(x)
                ys.append(y)
        if len(ys) < 10:
            return None
        X, Y = np.array(xs), np.array(ys)
        sx = _Scaler(X, self._kinds())
        med = float(np.median(Y))
        mad = float(np.median(np.abs(Y - med)) / MAD_SCALE) or 1.0
        n, p = X.shape
        if n <= p + 1:
            return None            # fewer days than inputs: unidentified, not fitted (see _models)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", ConvergenceWarning)
            model = LassoLarsIC(criterion="aic").fit(sx(X), np.arcsinh((Y - med) / mad))
        return sx, model, med, mad

    def _models(self, minutes: int) -> dict:
        """Fitted (scaler, lasso, median, mad) per (window, slot), once per fit() and resolution."""
        cache = self.__dict__.setdefault("_cache", {})
        if minutes not in cache:
            slots = sorted({s for _, _, f in self.days for s in slot_targets(f, minutes)})
            # A window with fewer days than inputs gives an unidentified regression (and AIC no noise
            # estimate): it is not fitted. With 103 inputs the 56/84-day windows are inactive and LEAR
            # uses its long window (ADR-D03 addendum, 2026-11-27).
            fits = {(w, s): self._fit_slot(s, minutes, self.days[-w:]) for w in self.windows for s in slots}
            cache[minutes] = fits
        return cache[minutes]

    def _predict_slots(self, x: np.ndarray, slots, minutes: int) -> np.ndarray:
        models = self._models(minutes)
        preds, n = np.zeros(len(slots)), np.zeros(len(slots))
        for w in self.windows:
            for i, slot in enumerate(slots):
                fitted = models.get((w, slot))
                if fitted is None:
                    continue
                sx, model, med, mad = fitted
                preds[i] += np.sinh(model.predict(sx(x[None, :]))[0]) * mad + med
                n[i] += 1
        if (n == 0).any():
            raise ValueError("lear: too few training days for some slots")
        return preds / n

    def predict(self, features: pl.DataFrame, quantiles=QUANTILES) -> QuantileForecast:
        f = features.sort("interval_start_utc")
        x = self._day_vector(f, self.use_load)
        if x is None:
            raise ValueError("lear: a required input profile is missing for this day")
        minutes = int(f["interval_minutes"][0])
        slots = list(zip(f["local_hour"].to_list(), f["local_minute"].to_list()))
        uniq = sorted(set(slots))
        point_u = dict(zip(uniq, self._predict_slots(x, uniq, minutes)))
        point = np.array([point_u[s] for s in slots])
        self._fit_ranges(minutes)
        return self.ranges.apply(f, point)

    def _fit_ranges(self, minutes: int):
        """In-sample errors of the averaged model over the last 84 training days (cached per resolution)."""
        key = (minutes, len(self.days), self.days[-1][0] if self.days else None)
        if getattr(self, "_ranges_key", None) == key:
            return
        rows = []
        for d, x, f in self.days[-84:]:
            t = slot_targets(f, minutes)
            slots = sorted(t)
            p = self._predict_slots(x, slots, minutes)
            rows += [{"local_hour": s[0], "price": t[s], "pred": float(v)} for s, v in zip(slots, p)]
        df = pl.DataFrame(rows)
        self.ranges = EmpiricalRanges().fit(df, df["pred"].to_numpy())
        self._ranges_key = key
