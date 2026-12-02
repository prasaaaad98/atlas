"""Reuse EIA's tested adapters for only the two pilot balancing authorities.

Called by registry construction. UTC daily fundamentals retain observed times;
being present here never makes a value eligible for a past bidding gate.
"""
from dataclasses import replace
import polars as pl
from atlas_pipelines.core.hashing import sha256_file
from atlas_pipelines.core.lake import absolute_path
from atlas_pipelines.core.pipeline import Pipeline
from atlas_pipelines.defs.eia import make_region_task, make_fuel_task, _write

def preserve_generation(new,previous):
    if previous is None: previous=new.head(0)
    for col in ('market','zone'):
        if previous.height and set(previous[col])!=set(new[col]):
            raise ValueError('generation vintage identity mismatch')
    keys=['interval_start_utc','source_type','kind','fetched_at_utc']
    return pl.concat([previous,new],how='diagonal_relaxed').unique(keys,keep='first').sort(keys)

def with_generation_vintages(task,market,ba):
    dataset=f'generation_vintages__{market.id}_{ba.lower()}'
    asset='silver.'+dataset
    current=f'silver.generation__{market.id}_{ba.lower()}'
    def run(ctx):
        previous=None
        # Seed from the previous validated current generation when the archive is
        # first introduced. Never rewrite or backdate an observation timestamp.
        ptr=ctx.resolve_input(asset,ctx.partition_key) or ctx.resolve_input(current,ctx.partition_key)
        if ptr:
            path=absolute_path(ctx.lake_root,ptr['uri'])
            if sha256_file(path)!=ptr['content_hash']: raise ValueError('generation vintage hash mismatch')
            previous=pl.read_parquet(path)
        mats,checks=task.fn(ctx)
        if any(c.severity=='blocking' and not c.passed for c in checks): return mats,checks
        new=next(m for m in mats if m.asset_key==current)
        frame=pl.read_parquet(absolute_path(ctx.lake_root,new.uri))
        mats.append(_write(ctx,preserve_generation(frame,previous),dataset,'generation-vintages-1'))
        return mats,checks
    return replace(task,fn=run,asset_outputs=task.asset_outputs+(asset,))


def us_fundamental_pipelines(registry):
    if 'us_ba' not in registry: return []
    market=registry['us_ba']
    bas=sorted({m.raw['gridstatus']['forecasting']['fundamentals_ba'] for m in registry.values()
                if 'gridstatus' in m.raw and 'forecasting' in m.raw['gridstatus']})
    tasks=[]
    for ba in bas:
        fuel=replace(make_fuel_task(market,ba),name='fuel_'+ba.lower())
        tasks += [make_region_task(market,ba),with_generation_vintages(fuel,market,ba)]
    return [Pipeline('us_fundamentals_daily','UTC',tuple(tasks),description='ERCO/PJM observed EIA demand and generation')] if tasks else []
