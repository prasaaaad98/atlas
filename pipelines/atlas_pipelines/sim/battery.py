"""Battery specs for the simulator (Phase C, C1): load and validate config/assets/*.yaml.

Why it exists: every simulated revenue depends on a handful of asset numbers. They live in
versioned config (representative specs move only with the methodology version, ADR-C02/C05), and
an impossible spec must fail loudly before any solve, never produce a number.
Who calls it: sim/optimise.py, the C3+ Atlas tasks, the C6 custom-run CLI, tests.
Invariants: energy = power × duration; 0 ≤ soc_min ≤ start, end ≤ soc_max ≤ 1; 0 < η ≤ 1, applied
on charging (`charge`, owner Q2: the index and its representative specs) or split as √η on charge
and √η on discharge (`split`, custom and benchmark runs only, e.g. RWTH 0.9025 = 0.95², Chalmers
0.93/0.93); cycle cap > 0, scaled by the local day's length when the spec says so
(owner Q7: 1.5 × 23/24 on spring-forward, × 25/24 on fall-back).
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import yaml

FIELDS = ("spec_id", "power_mw", "duration_h", "round_trip_efficiency", "efficiency_applied_on",
          "soc_min_frac", "soc_max_frac", "soc_start_frac", "soc_end_frac", "max_cycles_per_day",
          "cycle_cap_scales_with_day_length", "min_spread_per_mwh", "degradation_cost_per_mwh",
          "availability", "grid_limit_mw")
# Reserved for Phase E long-horizon runs (PHASE_C_PLAN.md §4.6): in the schema and validated now,
# disabled in Phase C. Optional in YAML (defaults below) so older specs still load.
RESERVED = {"capacity_fade_per_year": 0.0, "augmentation": "none"}


class SpecError(ValueError):
    pass


@dataclass(frozen=True)
class BatterySpec:
    spec_id: str
    power_mw: float
    duration_h: float
    round_trip_efficiency: float
    efficiency_applied_on: str
    soc_min_frac: float
    soc_max_frac: float
    soc_start_frac: float
    soc_end_frac: float
    max_cycles_per_day: float
    cycle_cap_scales_with_day_length: bool
    min_spread_per_mwh: float
    degradation_cost_per_mwh: float
    availability: float
    grid_limit_mw: float
    capacity_fade_per_year: float = 0.0
    augmentation: str = "none"

    @property
    def energy_mwh(self) -> float:
        return self.power_mw * self.duration_h

    @property
    def eta_charge(self) -> float:
        """Stored MWh per grid MWh charged."""
        return self.round_trip_efficiency if self.efficiency_applied_on == "charge" else self.round_trip_efficiency ** 0.5

    @property
    def eta_discharge(self) -> float:
        """Grid MWh per stored MWh discharged (1.0 when all losses sit on charging)."""
        return 1.0 if self.efficiency_applied_on == "charge" else self.round_trip_efficiency ** 0.5

    @property
    def max_rate_mw(self) -> float:
        """Charge and discharge limit: the smaller of rated power and grid limit, times availability."""
        return min(self.power_mw, self.grid_limit_mw) * self.availability

    def discharge_cap_mwh(self, day_hours: float) -> float:
        """Cycle cap as energy discharged in one local day (one cycle = energy_mwh discharged)."""
        scale = day_hours / 24.0 if self.cycle_cap_scales_with_day_length else 1.0
        return self.max_cycles_per_day * self.energy_mwh * scale

    def scaled(self, factor: float) -> "BatterySpec":
        """Same asset, power and energy times `factor` (price-taker scaling test)."""
        return BatterySpec(**{**self.__dict__, "spec_id": f"{self.spec_id}x{factor:g}",
                              "power_mw": self.power_mw * factor, "grid_limit_mw": self.grid_limit_mw * factor})


def from_dict(raw: dict, where: str = "spec") -> BatterySpec:
    missing = [k for k in FIELDS if k not in raw]
    extra = sorted(set(raw) - set(FIELDS) - set(RESERVED))
    if missing or extra:
        raise SpecError(f"{where}: missing {missing}, unknown {extra}")
    s = BatterySpec(**{k: raw[k] for k in FIELDS}, **{k: raw.get(k, v) for k, v in RESERVED.items()})
    fade = s.capacity_fade_per_year
    if not isinstance(fade, (int, float)) or isinstance(fade, bool) or fade != 0 or s.augmentation != "none":
        raise SpecError(f"{where}: capacity_fade_per_year must be 0 and augmentation 'none' in Phase C "
                        "(reserved for Phase E long-horizon runs)")
    nums = {k: getattr(s, k) for k in FIELDS if k not in ("spec_id", "efficiency_applied_on", "cycle_cap_scales_with_day_length")}
    if not all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in nums.values()):
        raise SpecError(f"{where}: numeric fields must be numbers")
    if not isinstance(s.cycle_cap_scales_with_day_length, bool) or not s.spec_id:
        raise SpecError(f"{where}: spec_id and cycle_cap_scales_with_day_length (true/false) are required")
    if s.efficiency_applied_on not in ("charge", "split"):
        raise SpecError(f"{where}: efficiency_applied_on must be 'charge' (owner Q2; the index) or 'split' (custom runs)")
    checks = [
        (s.power_mw > 0 and s.duration_h > 0 and s.grid_limit_mw > 0, "power, duration and grid limit must be > 0"),
        (0 < s.round_trip_efficiency <= 1, "round_trip_efficiency must be in (0, 1]"),
        (0 <= s.soc_min_frac <= s.soc_start_frac <= s.soc_max_frac <= 1, "need 0 <= soc_min <= soc_start <= soc_max <= 1"),
        (s.soc_min_frac <= s.soc_end_frac <= s.soc_max_frac, "soc_end must lie within [soc_min, soc_max]"),
        (s.max_cycles_per_day > 0, "max_cycles_per_day must be > 0"),
        (s.min_spread_per_mwh >= 0 and s.degradation_cost_per_mwh >= 0, "hurdles must be >= 0"),
        (0 < s.availability <= 1, "availability must be in (0, 1]"),
    ]
    bad = [msg for ok, msg in checks if not ok]
    if bad:
        raise SpecError(f"{where}: {'; '.join(bad)}")
    return s


def load_spec(path: Path) -> BatterySpec:
    raw = yaml.safe_load(Path(path).read_text(encoding="utf-8")) or {}
    return from_dict(raw, str(path))
