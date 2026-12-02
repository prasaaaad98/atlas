"""Reuse EIA's tested adapters for only the two pilot balancing authorities.

Called by registry construction. UTC daily fundamentals retain observed times;
being present here never makes a value eligible for a past bidding gate.
"""
from dataclasses import replace
from atlas_pipelines.core.pipeline import Pipeline
from atlas_pipelines.defs.eia import make_region_task, make_fuel_task


def us_fundamental_pipelines(registry):
    if 'us_ba' not in registry: return []
    market=registry['us_ba']
    bas=sorted({m.raw['gridstatus']['forecasting']['fundamentals_ba'] for m in registry.values()
                if 'gridstatus' in m.raw and 'forecasting' in m.raw['gridstatus']})
    tasks=[]
    for ba in bas:
        tasks += [make_region_task(market,ba), replace(make_fuel_task(market,ba),name='fuel_'+ba.lower())]
    return [Pipeline('us_fundamentals_daily','UTC',tuple(tasks),description='ERCO/PJM observed EIA demand and generation')] if tasks else []
