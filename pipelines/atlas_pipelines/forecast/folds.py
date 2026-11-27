"""Walk-forward folds (PHASE_D_PLAN.md §5.2; ADR-D05).

Why it exists: the test period (at least 12 months per zone) is split into contiguous rolling folds
(3-4, MRINN-style). Each fold has a validation window just before it (for tuning, never the test
fold) and trains only on data before the day being forecast. Deterministic: same inputs, same folds.
Who calls it: forecast/walkforward.py, the backtest CLI, tests.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta


@dataclass(frozen=True)
class Fold:
    name: str
    test_first: date
    test_last: date
    validation_first: date
    validation_last: date

    def days(self) -> list[date]:
        return [self.test_first + timedelta(days=i) for i in range((self.test_last - self.test_first).days + 1)]


def make_folds(test_first: date, test_last: date, n_folds: int, validation_days: int = 56) -> list[Fold]:
    if test_last < test_first or n_folds < 1:
        raise ValueError("need test_first <= test_last and n_folds >= 1")
    total = (test_last - test_first).days + 1
    if n_folds > total:
        raise ValueError("more folds than test days")
    base, extra = divmod(total, n_folds)
    folds, start = [], test_first
    for i in range(n_folds):
        length = base + (1 if i < extra else 0)
        end = start + timedelta(days=length - 1)
        folds.append(Fold(f"f{i + 1}", start, end, start - timedelta(days=validation_days), start - timedelta(days=1)))
        start = end + timedelta(days=1)
    return folds
