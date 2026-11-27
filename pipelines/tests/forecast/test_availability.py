"""D1: point-in-time availability (ADR-D01). The leakage tests required by PHASE_D_PLAN.md §11 D1.

Proves:
  - as_of is gate closure on D-1 from the registry (12:00 local; CET in winter, CEST in summer);
  - prices of D-1 are allowed and prices of D itself fail (LeakageError): the target never leaks;
  - the load forecast is known 2 h before gate closure by rule in history mode; in live mode its own
    first-seen time decides, so a vintage fetched after as_of fails;
  - wind/solar is refused in every zone (not available until measured); excluded inputs are refused;
  - a weather run initialised 00 UTC on D-1 is allowed, a 06 UTC run of D-1 fails in summer
    (published ~12 UTC, after the 10:00 UTC gate closure).
No network, no lake.
"""

from datetime import date, datetime, timedelta, timezone

import pytest

from atlas_pipelines.core.markets import load_registry
from atlas_pipelines.forecast.availability import Gate, LeakageError, Unavailable, as_of_for, load_rules
from conftest import REPO

M = load_registry(REPO / "config" / "markets")["entsoe"]
RULES = load_rules()
UTC = timezone.utc
WINTER, SUMMER = date(2026, 1, 15), date(2026, 7, 15)


def gate(day=WINTER, zone="DE_LU", mode="history"):
    return Gate(RULES, M, zone, day, mode)


def test_as_of_is_gate_closure_on_the_day_before():
    assert as_of_for(M, WINTER) == datetime(2026, 1, 14, 11, 0, tzinfo=UTC)    # 12:00 CET
    assert as_of_for(M, SUMMER) == datetime(2026, 7, 14, 10, 0, tzinfo=UTC)    # 12:00 CEST


def test_prices_of_the_day_before_pass_and_the_delivery_day_fails():
    g = gate()
    g.check("da_prices_own_zone", WINTER - timedelta(days=1), "h1")
    with pytest.raises(LeakageError, match="after as_of"):
        g.check("da_prices_own_zone", WINTER, "h0")
    assert [r.input for r in g.reads] == ["da_prices_own_zone"]       # the failed read is not recorded


def test_load_forecast_by_rule_in_history_and_by_first_seen_live():
    late_fetch = datetime(2026, 11, 27, 5, 24, tzinfo=UTC)            # a backfill, long after delivery
    r = gate().check("load_forecast_da", WINTER, "h", fetched_at=late_fetch)
    assert r.known_at == as_of_for(M, WINTER) - timedelta(hours=2) and r.status == "assumed"
    live = gate(mode="live")
    live.check("load_forecast_da", WINTER, "h", fetched_at=datetime(2026, 1, 14, 9, 30, tzinfo=UTC))
    with pytest.raises(LeakageError):
        live.check("load_forecast_da", WINTER, "h", fetched_at=datetime(2026, 1, 14, 11, 30, tzinfo=UTC))
    with pytest.raises(LeakageError, match="first-seen"):
        live.check("load_forecast_da", WINTER, "h")


@pytest.mark.parametrize("zone", ["DE_LU", "ES", "SE3"])
def test_wind_solar_and_excluded_inputs_are_refused(zone):
    g = gate(zone=zone)
    for name in ("wind_solar_forecast_da", "net_load_da", "gas_carbon", "generation_outages", "da_prices_neighbours"):
        with pytest.raises(Unavailable):
            g.check(name, WINTER, "h", fetched_at=datetime(2026, 1, 13, tzinfo=UTC))


def test_weather_run_must_be_published_before_as_of():
    g = gate(day=SUMMER)
    g.check("weather_forecast", SUMMER, "w", run_init=datetime(2026, 7, 14, 0, 0, tzinfo=UTC))   # out ~06 UTC
    with pytest.raises(LeakageError):
        g.check("weather_forecast", SUMMER, "w", run_init=datetime(2026, 7, 14, 6, 0, tzinfo=UTC))  # ~12 UTC
    with pytest.raises(LeakageError, match="init time"):
        g.check("weather_forecast", SUMMER, "w")


def test_unknown_input_and_bad_mode_fail():
    with pytest.raises(Unavailable):
        gate().check("tomorrow_actual_prices", WINTER, "x")
    with pytest.raises(ValueError):
        gate(mode="peek")
