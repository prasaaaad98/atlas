"""C7/C8: config/schedules/sim.yaml is valid, names only real pipelines, and keeps the D-2 lag.

Proves the Phase C schedules can be applied as written: every pipeline exists, the daily runs
build the day the registry's publishing lag allows (offset = -publishing_lag_days), the index
rebuilds its finished month once after the last D-2 days arrive, and the report runs for the
previous month after that rebuild. No network, no control plane.
"""

from atlas_pipelines.cli import load_schedules, schedule_body
from atlas_pipelines.core.markets import load_registry
from atlas_pipelines.defs import build_pipelines
from atlas_pipelines.defs.sim_spreads import simulation_section
from conftest import REPO

CONFIG = REPO / "config" / "schedules" / "sim.yaml"


def test_sim_schedules_name_real_pipelines_and_keep_the_publishing_lag():
    registry = load_registry(REPO / "config" / "markets")
    schedules = load_schedules(CONFIG)
    assert set(schedules) <= set(build_pipelines(registry))
    lag = simulation_section(registry["entsoe"])["publishing_lag_days"]
    for name in ("spread_index_entsoe_daily", "sim_entsoe_daily"):
        assert schedule_body(schedules[name])["partition_offset_days"] == -lag
    index = schedule_body(schedules["index_entsoe_monthly"])
    assert index["partition_grain"] == "month" and index["refetch_after_days"] == [3] and lag < 3
    rep = schedule_body(schedules["report_entsoe_monthly"])
    assert (rep["partition_grain"], rep["partition_offset_months"]) == ("month", -1)
    # the report (day 5) runs after the index's final rebuild (3 days after the month ended)
    assert int(schedules["report_entsoe_monthly"]["cron"].split()[2]) > 1 + index["refetch_after_days"][0]


def test_shadow_schedules_run_before_gate_closure_and_never_catch_up():
    """D8: the shadow run fires for tomorrow before the registry's gate closure and never catches up
    (a late forecast is a miss, ADR-D06); scoring runs for yesterday."""
    registry = load_registry(REPO / "config" / "markets")
    schedules = load_schedules(REPO / "config" / "schedules" / "shadow.yaml")
    assert set(schedules) <= set(build_pipelines(registry))
    sh = schedules["shadow_entsoe_daily"]
    gate = registry["entsoe"].product("DAM").gate_closure_local
    assert sh["catchup"] is False and sh["offset_days"] == 1 and sh["tz"] == registry["entsoe"].timezone
    hh, mm = (int(x) for x in sh["cron"].split()[1::-1])
    assert (hh, mm) < tuple(int(x) for x in gate.split(":"))
    assert schedules["shadow_score_entsoe_daily"]["offset_days"] == -1


def test_month_grain_schedules_do_not_ask_for_catchup():
    """The control plane rejects catch-up on month-grain schedules (HTTP 400, 2026-11-28); every schedule
    file must respect that, or `schedules apply` fails for those pipelines."""
    for f in (REPO / "config" / "schedules").glob("*.yaml"):
        for name, spec in load_schedules(f).items():
            if spec.get("grain") == "month":
                assert not spec.get("catchup"), f"{f.name}: {name}"
