"""Point-in-time feature frames for one zone and delivery day (Phase D, D1).

Why it exists: every model in Phase D trains and predicts on the same frame, built only from values
available at as_of (gate closure on D-1). Each read goes through availability.Gate, so a value known
after as_of fails the build (LeakageError) instead of entering a feature. One row per interval of D
(the registry's intervals: 24/23/25 hours, 96/92/100 quarter-hours after 2025-10-01).
Who calls it: defs/features_entsoe.py (gold.features), tests, `make demo-d1`.

Feature set fs-1 (PHASE_D_PLAN.md §3; D0 decisions):
  calendar   interval of day, local hour/minute, weekday, month, weekend, public holiday, special day
             (only if announced by as_of), DST transition;
  prices     own-zone day-ahead price at the same local clock time on D-1, D-2, D-3, D-7, plus D-1
             mean/min/max and D-7 mean (map_to_day rules from Phase C: switch week repeats hourly
             values; spring-forward gaps take the next hour's minute);
  load       ENTSO-E day-ahead total load forecast for D, aligned to D's intervals (finer source
             averaged, coarser repeated). History mode uses the EARLIEST stored vintage (closest to
             the original publication); live mode the latest vintage first seen before as_of.
Not yet: wind/solar (unavailable until measured, ADR-D01), weather (D1 adapter pending), neighbours.
Missing inputs stay null and are listed; nothing is filled or interpolated.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone

import polars as pl

from atlas_pipelines.core.schemas import FEATURES
from atlas_pipelines.forecast.availability import Gate, LeakageError, Unavailable
from atlas_pipelines.sim.forecasters.base import map_to_day

FEATURE_SET = "fs-1"
PRICE_LAGS = (1, 2, 3, 7)

# A loader returns (frame, snapshot_id) for a source day, or None when that partition doesn't exist.
Loader = Callable[[date], "tuple[pl.DataFrame, str] | None"]


@dataclass
class FeatureFrame:
    frame: pl.DataFrame
    gate: Gate
    missing: list[str]

    def provenance(self) -> list[dict]:
        return [{"input": r.input, "source_day": r.source_day.isoformat(), "known_at": r.known_at.isoformat(),
                 "status": r.status, "snapshot_id": r.snapshot_id,
                 "fetched_at": r.fetched_at.isoformat() if r.fetched_at else None} for r in self.gate.reads]


def align(source: pl.DataFrame, value: str, starts: list[datetime], minutes: int) -> list[float | None]:
    """Values of the same day placed on the target intervals by UTC instant: a finer source is
    averaged over each target interval, a coarser source repeated. A target interval with no source
    value stays None."""
    src = source.sort("interval_start_utc").select("interval_start_utc", "interval_minutes", value)
    out = []
    for s in starts:
        e = s + timedelta(minutes=minutes)
        inside = src.filter((pl.col("interval_start_utc") >= s) & (pl.col("interval_start_utc") < e))
        if inside.height:
            out.append(inside[value].mean())
            continue
        cover = src.filter((pl.col("interval_start_utc") <= s) &
                           (pl.col("interval_start_utc") + pl.duration(minutes=pl.col("interval_minutes")) > s))
        out.append(cover[value][0] if cover.height else None)
    return out


def build_frame(market, zone: str, day: date, gate: Gate, prices: Loader, demand: Loader,
                calendar: Loader) -> FeatureFrame:
    if (gate.zone, gate.delivery_day) != (zone, day):
        raise ValueError("gate is for another zone or day")
    tz = market.tz
    iv = market.intervals("DAM", day)
    starts = [i.start_utc for i in iv]
    minutes = int((iv[0].end_utc - iv[0].start_utc).total_seconds() // 60)
    local = [s.astimezone(tz) for s in starts]
    cols: dict[str, list] = {
        "market": [market.product("DAM").canonical_market] * len(iv), "zone": [zone] * len(iv),
        "delivery_date": [day] * len(iv), "interval_start_utc": starts, "interval_minutes": [minutes] * len(iv),
        "interval_of_day": [i.block for i in iv], "local_hour": [t.hour for t in local],
        "local_minute": [t.minute for t in local], "weekday": [day.weekday()] * len(iv), "month": [day.month] * len(iv),
    }
    missing: list[str] = []

    # Calendar: always known, except a special day announced after as_of.
    cal = calendar(day)
    row = None
    if cal is not None:
        df, snap = cal
        hit = df.filter((pl.col("zone") == zone) & (pl.col("local_date") == day))
        if hit.height:
            gate.check("calendar", day, snap)
            row = hit.row(0, named=True)
    if row is None:
        missing.append("calendar")
    announced = row is not None and row["is_special_day"] and row["special_day_announced_on"] is not None \
        and row["special_day_announced_on"] <= gate.as_of.date()
    cols |= {"is_weekend": [row["is_weekend"] if row else None] * len(iv),
             "is_public_holiday": [row["is_public_holiday"] if row else None] * len(iv),
             "is_special_day": [bool(announced) if row else None] * len(iv),
             "dst_transition": [row["dst_transition"] if row else None] * len(iv)}

    # Own-zone prices on earlier days, placed by local clock time.
    lag_frames = {}
    for k in sorted(set(PRICE_LAGS) | {7}):
        got = prices(day - timedelta(days=k))
        if got is None:
            missing.append(f"price_d{k}")
            continue
        df, snap = got
        gate.check("da_prices_own_zone", day - timedelta(days=k), snap)
        lag_frames[k] = df
    for k in PRICE_LAGS:
        cols[f"price_d{k}"] = map_to_day(lag_frames[k], starts, minutes, tz) if k in lag_frames else [None] * len(iv)
    d1 = lag_frames.get(1)
    cols |= {"d1_mean": [d1["price"].mean() if d1 is not None else None] * len(iv),
             "d1_min": [d1["price"].min() if d1 is not None else None] * len(iv),
             "d1_max": [d1["price"].max() if d1 is not None else None] * len(iv),
             "d7_mean": [lag_frames[7]["price"].mean() if 7 in lag_frames else None] * len(iv)}

    # Day-ahead load forecast for D, one vintage chosen by mode.
    load = [None] * len(iv)
    if gate.usable("load_forecast_da"):
        got = demand(day)
        fc = got[0].filter(pl.col("kind") == "forecast") if got is not None else None
        if fc is None or fc.is_empty():
            missing.append("load_forecast_da")
        else:
            vintages = sorted(fc["fetched_at_utc"].unique().to_list())
            if gate.mode == "live":
                vintages = [v for v in vintages if v <= gate.as_of]
            if not vintages:
                missing.append("load_forecast_da")
            else:
                chosen = vintages[-1] if gate.mode == "live" else vintages[0]
                gate.check("load_forecast_da", day, got[1], fetched_at=chosen)
                v = fc.filter(pl.col("fetched_at_utc") == chosen)
                load = align(v, "demand_mw", starts, minutes)
    else:
        missing.append("load_forecast_da")
    cols["load_fc_mw"] = load

    cols |= {"feature_set": [FEATURE_SET] * len(iv), "as_of": [gate.as_of.astimezone(timezone.utc)] * len(iv),
             "snapshot_ids": [",".join(sorted({r.snapshot_id for r in gate.reads if r.snapshot_id}))] * len(iv)}
    frame = pl.DataFrame(cols, schema={c: t for c, (t, _) in FEATURES.items()})
    return FeatureFrame(frame, gate, missing)


__all__ = ["FEATURE_SET", "FeatureFrame", "LeakageError", "Unavailable", "align", "build_frame"]
