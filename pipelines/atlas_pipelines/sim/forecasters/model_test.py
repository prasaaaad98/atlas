"""`model:test`: a dummy model forecaster proving the Phase D interface end to end (C4/C8 exit item).

Why it exists: PHASE_C_PLAN.md §11 asks that a model forecaster (foresight `model:<id>`) run through
the same harness, point-in-time guard, settlement and gold rows as the naive ones before Phase D
builds real models. This is not a model: it averages D-1 and D-7 (both known at gate closure),
placed on D's intervals by local clock time. It is never part of the index (index.LOWER_CANDIDATES
lists only the naive forecasters) and runs only when asked (`sim run --foresight model:test`, tests).
Who calls it: sim/harness.py through study runs and tests. Reads only through PriceHistory.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta

from atlas_pipelines.sim.forecasters.base import PriceHistory, map_to_day


class ModelTest:
    name = "model:test"

    def predict(self, history: PriceHistory, day: date, target_starts: list[datetime], target_minutes: int, tz):
        d1, d7 = history.day(day - timedelta(days=1)), history.day(day - timedelta(days=7))
        if d1 is None or d7 is None:
            return None
        a = map_to_day(d1, target_starts, target_minutes, tz)
        b = map_to_day(d7, target_starts, target_minutes, tz)
        return [round((x + y) / 2, 6) for x, y in zip(a, b)]


MODEL_TEST = ModelTest()
