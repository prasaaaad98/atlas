"""PHASE_C_PLAN.md §4.6 and §11: the simulator is ready for Phase E scenarios and Phase D models.

Proves, with no lake and no Atlas:
  - the simulator runs on a synthetic FUTURE-dated price series (2040, 15-min, DST day included)
    and its modules import nothing from the lake, the manifest or the Atlas worker;
  - registry rules by date resolve for dates after today (interval length, SDAC price limits);
  - every result is labelled price_source / scenario_id / price_basis; Phase C rows say actual /
    null / nominal; a scenario label is accepted by the simulator but REFUSED by the index
    (index tables stay actual-only); inconsistent labels fail before any solve;
  - the reserved spec fields are validated and disabled (capacity fade 0, augmentation none);
  - a dummy `model:test` forecaster runs end to end through the realistic harness (Phase D interface).
Prices here are hand-made test inputs (a smooth daily shape), not market data.
"""

import json
import subprocess
import sys
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone

import numpy as np
import polars as pl
import pytest

from atlas_pipelines.core.schemas import FX_RATES
from atlas_pipelines.defs.sim_entsoe import representative_specs
from atlas_pipelines.sim import harness, index, run
from atlas_pipelines.sim.battery import SpecError, from_dict
from atlas_pipelines.sim.forecasters.base import PriceHistory, gate_closure
from atlas_pipelines.sim.forecasters.model_test import MODEL_TEST
from atlas_pipelines.sim.forecasters.naive import NAIVE
from sim_helpers import M

SPECS = representative_specs()


def synthetic_day(day: date) -> pl.DataFrame:
    """A test price shape on the registry's intervals for `day` (cheap night, two peaks)."""
    iv = M.intervals("DAM", day)
    hours = np.array([(i.start_utc.astimezone(M.tz).hour + i.start_utc.astimezone(M.tz).minute / 60) for i in iv])
    price = np.round(60 + 40 * np.sin((hours - 9) / 24 * 4 * np.pi) + day.toordinal() % 7, 2)
    minutes = int((iv[0].end_utc - iv[0].start_utc).total_seconds() // 60)
    return pl.DataFrame({"market": "ENTSOE_DAM", "zone": "DE_LU", "currency": "EUR", "local_date": day,
                         "interval_start_utc": [i.start_utc for i in iv], "interval_minutes": minutes,
                         "price": price.astype(float)}).with_columns(pl.col("interval_minutes").cast(pl.Int16))


@pytest.mark.parametrize("day", [date(2040, 7, 1), date(2040, 3, 25), date(2040, 10, 28)])  # normal, spring, fall DST
def test_simulator_runs_on_a_future_dated_synthetic_series(day):
    prices = synthetic_day(day)
    assert prices.height == {date(2040, 7, 1): 96, date(2040, 3, 25): 92, date(2040, 10, 28): 100}[day]
    d, y, checks = run.run_day(prices, prices, SPECS, "perfect", day, prices.height, ["scenario-test"],
                               price_source="scenario", scenario_id="test-2040", price_basis="real-2025")
    assert all(c.passed for c in checks if c.severity == "blocking"), [c for c in checks if not c.passed]
    assert y.height == 3 and (y["revenue"] > 0).all()
    assert set(y["price_source"]) == {"scenario"} and set(y["scenario_id"]) == {"test-2040"} and set(y["price_basis"]) == {"real-2025"}


def test_simulator_modules_import_nothing_from_the_lake_or_atlas():
    code = ("import sys, json; import atlas_pipelines.sim.optimise, atlas_pipelines.sim.settle, atlas_pipelines.sim.run, "
            "atlas_pipelines.sim.battery, atlas_pipelines.sim.harness; "
            "print(json.dumps(sorted(m for m in sys.modules if m.startswith('atlas_pipelines'))))")
    mods = json.loads(subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True).stdout)
    forbidden = [m for m in mods if (m.split(".") + [""])[1] in ("worker", "cli", "defs") or m in (
        "atlas_pipelines.core.lake", "atlas_pipelines.core.manifest", "atlas_pipelines.core.runner", "atlas_pipelines.core.catalog")]
    assert not forbidden, forbidden


def test_registry_rules_resolve_for_future_dates():
    assert len(M.intervals("DAM", date(2035, 6, 1))) == 96            # 15-min rule continues
    assert len(M.intervals("DAM", date(2035, 3, 25))) == 92           # spring-forward 2035
    lo, hi, _ = M.product("DAM").limits_for(date(2035, 6, 1))
    assert (lo, hi) == M.product("DAM").limits_for(date(2026, 6, 1))[:2]   # the latest dated rule applies


def test_phase_c_rows_are_labelled_actual_nominal():
    prices = synthetic_day(date(2040, 7, 1))
    _, y, _ = run.run_day(prices, prices, SPECS[:1], "perfect", date(2040, 7, 1), 96, ["x"])
    assert (y["price_source"][0], y["scenario_id"][0], y["price_basis"][0]) == ("actual", None, "nominal")


@pytest.mark.parametrize("labels", [{"price_source": "scenario"},                      # scenario without an id
                                    {"price_source": "actual", "scenario_id": "s1"},   # id on actual prices
                                    {"price_source": "guess"},
                                    {"price_basis": "real"}])
def test_inconsistent_price_labels_fail_before_any_solve(labels):
    prices = synthetic_day(date(2040, 7, 1))
    with pytest.raises(ValueError, match="bad price labels"):
        run.run_day(prices, prices, SPECS, "perfect", date(2040, 7, 1), 96, ["x"], **labels)


def test_index_refuses_scenario_results():
    """Failure test: a scenario row in the index's input blocks the month (index tables stay actual-only)."""
    month = date(2040, 7, 1)
    frames = []
    for d in (month + timedelta(days=i) for i in range(3)):
        p = synthetic_day(d)
        frames.append(run.run_day(p, p, SPECS, "perfect", d, p.height, ["x"], price_source="scenario",
                                  scenario_id="test-2040", price_basis="nominal")[1])
    rates = pl.DataFrame(schema={c: t for c, (t, _) in FX_RATES.items()})
    _, _, checks = index.build(pl.concat(frames), rates, "ENTSOE_DAM", "DE_LU", month, {s.spec_id: 1.0 for s in SPECS})
    assert [(c.check_name, c.passed) for c in checks] == [("index_inputs_actual_only", False)]


def test_reserved_spec_fields_are_validated_and_disabled():
    base = {**SPECS[0].__dict__}
    assert from_dict(base).capacity_fade_per_year == 0 and from_dict(base).augmentation == "none"
    old = {k: v for k, v in base.items() if k not in ("capacity_fade_per_year", "augmentation")}
    assert from_dict(old) == SPECS[0]                                     # older specs still load
    for bad in ({"capacity_fade_per_year": 0.02}, {"augmentation": "year10"}, {"capacity_fade_per_year": "0"}):
        with pytest.raises(SpecError, match="reserved for Phase E"):
            from_dict({**base, **bad})


def test_model_test_forecaster_runs_end_to_end():
    """Phase D interface: model:test goes through the point-in-time guard, decides on its forecast,
    settles at actual prices and gets its own rows, next to the naive forecasters."""
    day = date(2040, 7, 8)
    days = {day - timedelta(days=k): synthetic_day(day - timedelta(days=k)) for k in range(0, 8)}
    known = lambda d: datetime.combine(d, datetime.min.time(), M.tz)  # noqa: E731  (registry rule)
    history = PriceHistory(days.get, known, gate_closure(day, "12:00", M.tz))
    ids = {d.isoformat(): f"h{d}" for d in days}
    _, y, checks = harness.run_all(days[day], SPECS, (*NAIVE, MODEL_TEST), history, day, 96, M.tz, ids)
    assert all(c.passed for c in checks if c.severity == "blocking"), [c.check_name for c in checks if not c.passed]
    m = y.filter(pl.col("foresight") == "model:test")
    assert m.height == 3 and (m["price_source"] == "actual").all()
    pit = next(c for c in checks if c.check_name == "point_in_time")
    assert {r["day"] for r in pit.metrics["reads"]["model:test"]} == {str(day - timedelta(days=1)), str(day - timedelta(days=7))}
    assert "model:test" not in index.LOWER_CANDIDATES
