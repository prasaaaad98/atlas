"""Forecaster interface and the point-in-time guard for realistic mode (Phase C, C4; ADR-C04).

Why it exists: a realistic run decides day D's schedule on a forecast built only from what was
known at gate closure (D-1 12:00 local). Forecasters never read prices directly: they ask a
`PriceHistory`, which refuses any day whose prices were not yet known at `as_of` and raises
LookaheadError, so a lookahead bug fails the run instead of inflating revenue.
When a day's prices count as known: registry `entsoe.simulation.price_known_at` (owner-approved
methodology vbi-1): "delivery_day_start_local", i.e. day X is known at 00:00 local of X. This is
later than the truth (SDAC publishes on X-1 after a 12:00 gate closure), so it can only hide
information, never leak it; the 14-day run's measured publication times may tighten it.
Who calls it: sim/harness.py, forecasters, tests. Phase D adds model forecasters here unchanged.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import date, datetime, time, timedelta

import polars as pl


class LookaheadError(RuntimeError):
    """A forecaster asked for data not yet known at its as_of time."""


class PriceHistory:
    """Read-only access to complete silver price days, gated by known_at(day) ≤ as_of."""

    def __init__(self, load: Callable[[date], pl.DataFrame | None], known_at: Callable[[date], datetime], as_of: datetime):
        self._load, self._known_at, self.as_of = load, known_at, as_of
        self.read: list[tuple[date, datetime]] = []   # every day handed out, with when it was known

    def day(self, d: date) -> pl.DataFrame | None:
        k = self._known_at(d)
        if k > self.as_of:
            raise LookaheadError(f"prices for {d} known at {k.isoformat()}, after as_of {self.as_of.isoformat()}")
        df = self._load(d)
        if df is not None:
            self.read.append((d, k))
        return df


def known_at_rule(rule: str, tz) -> Callable[[date], datetime]:
    if rule != "delivery_day_start_local":
        raise ValueError(f"unknown price_known_at rule {rule!r}")
    return lambda d: datetime.combine(d, time(0), tz)


def gate_closure(day: date, gate_local: str, tz) -> datetime:
    """as_of for delivery day `day`: gate closure on day-1, local time (registry gate_closure_local)."""
    hh, mm = (int(x) for x in gate_local.split(":"))
    return datetime.combine(day - timedelta(days=1), time(hh, mm), tz)


def map_to_day(source: pl.DataFrame, target_starts: list[datetime], target_minutes: int, tz) -> list[float]:
    """A source day's prices placed on the target day's intervals by LOCAL clock time.

    Rules (methodology vbi-1; a forecast's construction, never a fill of silver data):
      - same local time → same price; a fall-back day's repeated hour takes the source's value for
        that clock time each time;
      - source hourly, target 15-min (switch week, owner Q8): each hourly price repeats over its
        four quarter-hours;
      - a local time missing from the source (source is a spring-forward day, no 02:xx) takes the
        same minute of the next hour present (02:15 → 03:15), keeping the hour's shape;
      - source finer than target can't happen (the switch is one-way) and raises.
    """
    src = source.sort("interval_start_utc")
    smin = int(src["interval_minutes"][0])
    if smin < target_minutes:
        raise ValueError("source resolution finer than target")
    by_clock: dict[tuple[int, int], float] = {}
    for t, p in zip(src["interval_start_utc"], src["price"]):
        loc = t.astimezone(tz)
        by_clock.setdefault((loc.hour, loc.minute), float(p))   # first occurrence on a fall-back source
    clocks = sorted(by_clock)
    out = []
    for t in target_starts:
        loc = t.astimezone(tz)
        key = (loc.hour, loc.minute - loc.minute % smin)
        if key not in by_clock:  # absent clock time (spring-forward source): same minute, next hour present
            same_minute = [(h, key[1]) for h in range(key[0] + 1, 24) if (h, key[1]) in by_clock]
            later = [c for c in clocks if c > key]
            key = same_minute[0] if same_minute else (later[0] if later else clocks[-1])
        out.append(by_clock[key])
    return out
