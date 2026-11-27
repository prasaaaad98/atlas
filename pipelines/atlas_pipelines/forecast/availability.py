"""Point-in-time availability of forecast features (Phase D, D1; ADR-D01).

Why it exists: leakage is the main risk of Phase D (PHASE_D_PLAN.md §0). Every input a feature
builder reads for delivery day D passes through `Gate.check`, which computes when that value became
known (`known_at`) by the rule in config/features/availability.yaml and raises LeakageError if it
was after `as_of` (gate closure on D-1, from the registry). A run that leaks therefore fails; it
never produces a forecast.
Who calls it: forecast/features.py, tests, `make demo-d1`.

Two modes:
  - "history" (backtests): rule-based known_at (status sourced/assumed); a stored vintage's
    fetched_at is recorded but not required to precede as_of, because backfills fetched it later;
  - "live" (shadow forecasts, D8): for inputs whose rule depends on publication, the value's own
    first-seen time (bronze fetched_at) must precede as_of.
Invariant: known_at is never earlier than the truth we can prove; when unsure, the rule is the
conservative one (e.g. prices of day X count as known at the start of X, later than SDAC publishes).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path

import yaml

from atlas_pipelines.core import config

MODES = ("history", "live")


class LeakageError(RuntimeError):
    """A feature read a value that was not available at as_of."""


class Unavailable(LookupError):
    """The input is not usable for this zone at all (excluded, or not in available_for)."""


def load_rules(path: Path | None = None) -> dict:
    path = path or config.REPO_ROOT / "config" / "features" / "availability.yaml"
    raw = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    if raw.get("version") != 1 or "inputs" not in raw:
        raise ValueError(f"{path}: needs version: 1 and inputs")
    return raw


def as_of_for(market, delivery_day: date) -> datetime:
    """Gate closure on D-1, local time of the market (registry gate_closure_local)."""
    hh, mm = (int(x) for x in market.product("DAM").gate_closure_local.split(":"))
    return datetime.combine(delivery_day - timedelta(days=1), time(hh, mm), market.tz)


@dataclass
class Read:
    input: str
    source_day: date
    known_at: datetime
    status: str
    snapshot_id: str | None
    fetched_at: datetime | None = None


@dataclass
class Gate:
    """All reads for one zone and delivery day; `reads` is the provenance written with the features."""
    rules: dict
    market: object
    zone: str
    delivery_day: date
    mode: str = "history"
    reads: list[Read] = field(default_factory=list)

    def __post_init__(self):
        if self.mode not in MODES:
            raise ValueError(f"mode must be one of {MODES}")
        self.as_of = as_of_for(self.market, self.delivery_day)

    def spec(self, name: str) -> dict:
        try:
            return self.rules["inputs"][name]
        except KeyError:
            raise Unavailable(f"no availability rule for input {name!r}") from None

    def usable(self, name: str) -> bool:
        s = self.spec(name)
        return s["status"] != "excluded" and self.zone in s["available_for"]

    def known_at(self, name: str, source_day: date, fetched_at: datetime | None = None,
                 run_init: datetime | None = None) -> datetime:
        """When a value of `name` for delivery/source day `source_day` became known."""
        s = self.spec(name)
        rule = s["rule"]
        kind = rule["kind"]
        tz = self.market.tz
        if kind == "always":
            return datetime(1970, 1, 1, tzinfo=timezone.utc)   # known at any as_of
        if kind == "published_day_before":
            # Prices of day X: known at the start of X (conservative; methodology vbi-1).
            return datetime.combine(source_day, time(0), tz)
        if kind == "before_gate_closure_by_regulation":
            if self.mode == "live":
                return self._first_seen(name, fetched_at)
            return as_of_for(self.market, source_day) - timedelta(hours=float(rule["hours_before_gate_closure"]))
        if kind == "first_seen_before_as_of":
            return self._first_seen(name, fetched_at)
        if kind == "model_run":
            if run_init is None:
                raise LeakageError(f"{name}: a model-run value needs its run's init time")
            return run_init + timedelta(hours=float(rule["publication_delay_hours"]))
        if kind == "all_inputs_available":
            raise ValueError(f"{name}: derived input; check each of {rule['inputs']} instead")
        raise Unavailable(f"{name}: rule {kind!r} gives no availability")

    def _first_seen(self, name: str, fetched_at: datetime | None) -> datetime:
        if fetched_at is None:
            raise LeakageError(f"{name}: needs a first-seen (fetched_at) time in {self.mode} mode")
        return fetched_at

    def check(self, name: str, source_day: date, snapshot_id: str | None = None, *,
              fetched_at: datetime | None = None, run_init: datetime | None = None) -> Read:
        """Record one read, or raise: Unavailable (input not usable in this zone) or LeakageError."""
        if not self.usable(name):
            raise Unavailable(f"{name} is not available for {self.zone} (status {self.spec(name)['status']})")
        k = self.known_at(name, source_day, fetched_at, run_init)
        if k > self.as_of:
            raise LeakageError(f"{name} for {source_day} known at {k.isoformat()}, after as_of {self.as_of.isoformat()} "
                               f"(delivery day {self.delivery_day})")
        r = Read(name, source_day, k, self.spec(name)["status"], snapshot_id, fetched_at)
        self.reads.append(r)
        return r
