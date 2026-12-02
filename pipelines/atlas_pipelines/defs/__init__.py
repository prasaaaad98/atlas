"""Pipeline definitions, built from the market registry.

Who calls it: cli.py (local runner) and, from B7, the Atlas registration step.
"""

from __future__ import annotations

from atlas_pipelines.core.markets import Market
from atlas_pipelines.core.pipeline import Pipeline
from atlas_pipelines.defs.calendar import calendar_pipelines
from atlas_pipelines.defs.demo import demo_pipelines
from atlas_pipelines.defs.eia import eia_pipelines
from atlas_pipelines.defs.fx_ecb import fx_pipelines
from atlas_pipelines.defs.engine_demo import engine_demo_pipelines
from atlas_pipelines.defs.entsoe_balancing import balancing_pipelines
from atlas_pipelines.defs.entsoe_gold import gold_pipelines
from atlas_pipelines.defs.entsoe_generation import generation_pipelines
from atlas_pipelines.defs.entsoe_load import load_pipelines
from atlas_pipelines.defs.prices import price_pipelines
from atlas_pipelines.defs.sim_entsoe import sim_pipelines
from atlas_pipelines.defs.sim_index import index_pipelines
from atlas_pipelines.defs.sim_report import report_pipelines
from atlas_pipelines.defs.features_entsoe import features_pipelines
from atlas_pipelines.defs.shadow_entsoe import shadow_pipelines
from atlas_pipelines.defs.sim_spreads import spread_pipelines
from atlas_pipelines.defs.weather import weather_pipelines
from atlas_pipelines.defs.gridstatus_prices import gridstatus_pipelines
from atlas_pipelines.defs.gridstatus_analytics import analytics_pipelines
from atlas_pipelines.defs.gridstatus_live import live_pipelines
from atlas_pipelines.defs.us_fundamentals import us_fundamental_pipelines
from atlas_pipelines.defs.us_shadow import us_shadow_pipelines
from atlas_pipelines.defs.lt_benchmark import lt_benchmark_pipelines


def build_pipelines(registry: dict[str, Market]) -> dict[str, Pipeline]:
    pipelines = demo_pipelines(registry) + calendar_pipelines(registry) + engine_demo_pipelines() + eia_pipelines(registry) + price_pipelines(registry) + load_pipelines(registry) + generation_pipelines(registry) + gold_pipelines(registry) + balancing_pipelines(registry) + weather_pipelines(registry) + spread_pipelines(registry) + sim_pipelines(registry) + fx_pipelines() + index_pipelines(registry) + report_pipelines(registry) + features_pipelines(registry) + shadow_pipelines(registry)
    pipelines += gridstatus_pipelines()
    pipelines += analytics_pipelines()
    pipelines += live_pipelines()
    pipelines += us_fundamental_pipelines(registry)
    pipelines += us_shadow_pipelines(registry)
    pipelines += lt_benchmark_pipelines()
    by_name = {p.name: p for p in pipelines}
    if len(by_name) != len(pipelines):
        raise ValueError("duplicate pipeline names")
    return by_name
