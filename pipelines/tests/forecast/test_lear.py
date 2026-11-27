"""D3: LEAR (ADR-D03) on hand-made series with a known structure (test inputs, not market data).

Series: each day's hourly profile = 0.7 x the previous day's + 0.3 x a fixed shape + a weekday
offset (+25 on weekdays 0-4) + small noise. LEAR should learn this and beat persistence by a wide
margin. Also proves: profile rules on DST days (spring gap takes the next hour, fall-back repeat is
averaged); resolution mapping (hourly training day -> quarter-hour slots repeat the hour, finer day ->
hour mean); a missing input profile makes predict fail (no filling); fits are deterministic.
"""

from datetime import date, datetime, timedelta, timezone

import numpy as np
import polars as pl
import pytest

from atlas_pipelines.forecast.base import LagModel
from atlas_pipelines.forecast.models.lear import LEAR, hourly_profile, slot_targets

SHAPE = np.array([40, 35, 30, 30, 35, 50, 80, 110, 100, 80, 60, 50, 45, 50, 60, 80, 120, 160, 150, 120, 90, 70, 55, 45], float)


def series(n_days=200, seed=0):
    rng = np.random.default_rng(seed)
    start = date(2024, 1, 1)
    days = {start - timedelta(days=k): SHAPE.copy() for k in range(1, 8)}
    for i in range(n_days):
        d = start + timedelta(days=i)
        prev = days[d - timedelta(days=1)]
        days[d] = 0.7 * prev + 0.3 * SHAPE + (25.0 if d.weekday() < 5 else 0.0) + rng.normal(0, 1.0, 24)
    return days


def frame(days, d):
    t0 = datetime(d.year, d.month, d.day, tzinfo=timezone.utc)
    return pl.DataFrame({
        "delivery_date": [d] * 24, "interval_start_utc": [t0 + timedelta(hours=h) for h in range(24)],
        "interval_minutes": [60] * 24, "local_hour": list(range(24)), "local_minute": [0] * 24, "weekday": [d.weekday()] * 24,
        "price_d1": days[d - timedelta(days=1)], "price_d2": days[d - timedelta(days=2)],
        "price_d3": days[d - timedelta(days=3)], "price_d7": days[d - timedelta(days=7)],
        "load_fc_mw": [None] * 24, "price": days[d]}).with_columns(pl.col("load_fc_mw").cast(pl.Float64))


def test_lear_learns_the_structure_and_beats_persistence():
    days = series()
    train = pl.concat([frame(days, date(2024, 1, 1) + timedelta(days=i)) for i in range(180)])
    lear, naive = LEAR().fit(train), LagModel("naive_persistence", "price_d1").fit(train)
    errs_l, errs_n = [], []
    for i in range(180, 200):
        f = frame(days, date(2024, 1, 1) + timedelta(days=i))
        a = f["price"].to_numpy()
        errs_l.append(np.abs(lear.predict(f.drop("price")).median - a).mean())
        errs_n.append(np.abs(naive.predict(f.drop("price")).median - a).mean())
    assert np.mean(errs_l) < 2.0 and np.mean(errs_l) < 0.2 * np.mean(errs_n)
    assert not lear.use_load                      # no load history: prices-only LEAR, by design


def test_predictions_are_deterministic():
    days = series(160)
    train = pl.concat([frame(days, date(2024, 1, 1) + timedelta(days=i)) for i in range(140)])
    f = frame(days, date(2024, 1, 1) + timedelta(days=140)).drop("price")
    assert np.array_equal(LEAR().fit(train).predict(f).values, LEAR().fit(train).predict(f).values)


def test_missing_input_profile_fails_instead_of_filling():
    days = series(160)
    train = pl.concat([frame(days, date(2024, 1, 1) + timedelta(days=i)) for i in range(140)])
    f = frame(days, date(2024, 1, 1) + timedelta(days=140)).drop("price").with_columns(
        pl.when(pl.col("local_hour") == 5).then(None).otherwise(pl.col("price_d7")).alias("price_d7"))
    with pytest.raises(ValueError, match="missing"):
        LEAR().fit(train).predict(f)


def test_dst_profiles_spring_gap_takes_next_hour_and_fall_repeat_is_averaged():
    spring = pl.DataFrame({"local_hour": [h for h in range(24) if h != 2], "v": [float(h) for h in range(24) if h != 2]})
    assert hourly_profile(spring, "v")[2] == 3.0 and len(hourly_profile(spring, "v")) == 24
    fall = pl.DataFrame({"local_hour": list(range(24)) + [2], "v": [float(h) for h in range(24)] + [12.0]})
    assert hourly_profile(fall, "v")[2] == pytest.approx(7.0)


def test_resolution_mapping_between_training_days_and_slots():
    hourly = pl.DataFrame({"local_hour": [0, 1], "local_minute": [0, 0], "interval_minutes": [60, 60], "price": [10.0, 20.0]})
    q = slot_targets(hourly, 15)
    assert q[(0, 0)] == q[(0, 45)] == 10.0 and q[(1, 30)] == 20.0
    quarter = pl.DataFrame({"local_hour": [0] * 4, "local_minute": [0, 15, 30, 45], "interval_minutes": [15] * 4,
                            "price": [1.0, 2.0, 3.0, 6.0]})
    assert slot_targets(quarter, 60) == {(0, 0): 3.0} and slot_targets(quarter, 15)[(0, 45)] == 6.0


def test_too_little_history_fails_instead_of_guessing():
    """Fewer training days than LEAR's 103 inputs in every window: AIC has no noise-variance estimate,
    so the model refuses to forecast rather than fit an unidentified regression."""
    days = series(120)
    train = pl.concat([frame(days, date(2024, 1, 1) + timedelta(days=i)) for i in range(100)])
    with pytest.raises(ValueError, match="too few"):
        LEAR().fit(train).predict(frame(days, date(2024, 1, 1) + timedelta(days=100)).drop("price"))
