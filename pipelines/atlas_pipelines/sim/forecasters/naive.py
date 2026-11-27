"""Naive forecasters shipped in Phase C (C4): persistence (D-1) and weekday_lag7 (D-7).

Why they exist: the realistic lower band (ADR-C03) needs forecasts any operator could have made
at gate closure. persistence: D-1's prices as D's forecast (D-1 known at D-1 00:00 < gate
closure D-1 12:00). weekday_lag7: the same weekday a week earlier. Both read only through
PriceHistory, so they can't see D. Placement on D's intervals: base.map_to_day.
Who calls it: sim/harness.py. A missing source day gives no forecast (None), never a substitute.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta

from atlas_pipelines.sim.forecasters.base import PriceHistory, map_to_day


class Lagged:
    def __init__(self, name: str, lag_days: int):
        self.name, self.lag_days = name, lag_days

    def predict(self, history: PriceHistory, day: date, target_starts: list[datetime], target_minutes: int, tz):
        src = history.day(day - timedelta(days=self.lag_days))
        if src is None:
            return None
        return map_to_day(src, target_starts, target_minutes, tz)


PERSISTENCE = Lagged("persistence", 1)
WEEKDAY_LAG7 = Lagged("weekday_lag7", 7)
NAIVE = (PERSISTENCE, WEEKDAY_LAG7)
