"""Single-hub hosted DA pipelines: monthly network chunks, daily offline outputs.

Every accepted month is complete for its configured range. Daily consumers use
catalog pointers and verify hashes. No bulk query is made without a shared budget.
"""
import json
from datetime import date, datetime, timedelta, timezone

import polars as pl

from atlas_pipelines.core.hashing import sha256_file
from atlas_pipelines.core.lake import absolute_path, attempt_dir, relative_uri, write_parquet_atomic
from atlas_pipelines.core.pipeline import Pipeline, TaskDef
from atlas_pipelines.core.task import CheckResult, Materialization, RetryableTaskError
from atlas_pipelines.sources.adapter import write_bronze
from atlas_pipelines.sources.gridstatus import client
from atlas_pipelines.sources.gridstatus.prices import contracts, day_bounds, parse_day, timestamp
from atlas_pipelines.sim.run import run_day
from atlas_pipelines.defs.sim_entsoe import representative_specs
from atlas_pipelines.defs.eia import _write_gold

VERSION = 'gridstatus-da-1'


def month_end(day):
    return (day.replace(day=28) + timedelta(days=4)).replace(day=1)


def daily_frames(raw, c, start, end, uri):
    obj = json.loads(raw)
    if obj.get('meta', {}).get('hasNextPage') is not False:
        raise ValueError('chunk pagination incomplete; do not publish truncated prices')
    groups = {}
    from zoneinfo import ZoneInfo
    for row in obj['data']:
        day = timestamp(row['interval_start_utc']).astimezone(ZoneInfo(c['timezone'])).date()
        if not start <= day < end:
            raise ValueError('row outside requested delivery range')
        groups.setdefault(day, []).append(row)
    frames = []
    day = start
    while day < end:
        frame = parse_day(json.dumps({'data': groups.get(day, []), 'meta': {'hasNextPage': False}}).encode(), c, day, uri)
        frames.append(frame)
        day += timedelta(days=1)
    return frames


def write_silver(ctx, df, dataset, grain):
    path = attempt_dir(ctx.lake_root, 'silver', dataset, grain, ctx.partition_key, ctx.attempt_id) / 'part-0.parquet'
    write_parquet_atomic(df, path)
    return Materialization('silver.' + dataset, ctx.partition_key, relative_uri(ctx.lake_root, path),
                           df.height, sha256_file(path), 'power_prices-1', VERSION)


def monthly_task(name, c):
    slug = name + '_' + c['zone'].lower()
    dataset = 'gridstatus_price_month__' + slug
    raw_asset = 'bronze.gridstatus_day_ahead__' + slug
    def run(ctx):
        start = date.fromisoformat(ctx.partition_key)
        if start.day != 1:
            raise ValueError('monthly partition must be first of month')
        end = min(month_end(start), date.fromisoformat(c['history_end']) + timedelta(days=1))
        if start < date.fromisoformat(c['history_start']) or start >= end:
            raise ValueError('month outside frozen history range')
        a = day_bounds(start, c['timezone'])[0]
        b = day_bounds(end, c['timezone'])[0]
        expected = int((b-a).total_seconds() // 3600)
        bound = expected + 1  # detect one extra row rather than silently truncate it
        params = dict(start_time=a.isoformat(), end_time=b.isoformat(), filter_column='location',
                      filter_value=c['location'], filter_operator='=', limit=bound, page_size=bound,
                      return_format='json')
        res = client.fetch(c['dataset'], params, bound)
        if res.outcome == 'unknown':
            raise RetryableTaskError('network', 'Grid Status request outcome unknown')
        bronze = write_bronze(ctx, source='gridstatus', dataset='day_ahead__'+slug, partition_field='month',
                              filename='response.json', data=res.body, fetched_at=datetime.now(timezone.utc),
                              source_url=res.url_redacted, http_status=res.status, code_version=VERSION)
        mats, checks = [bronze.materialization], list(bronze.checks)
        if res.status == 429 or (res.status is not None and res.status >= 500):
            raise RetryableTaskError(
                'rate_limited' if res.status == 429 else 'server_error',
                f'Grid Status HTTP {res.status}; bounded retry',
                retry_after_s=max(60, res.retry_after_s or 0),
                materializations=mats, checks=checks)
        if res.status != 200:
            return mats, checks
        try:
            frames = daily_frames(res.body, c, start, end, bronze.materialization.uri)
        except (ValueError, KeyError, TypeError) as e:
            return mats, checks + [CheckResult('complete_price_month', 'blocking', False, {'error': str(e)})]
        df = pl.concat(frames)
        mats.append(write_silver(ctx, df, dataset, 'month'))
        checks.append(CheckResult('complete_price_month', 'blocking', True, {'rows': df.height, 'days': len(frames)}))
        return mats, checks
    return TaskDef('fetch_'+name, run, asset_outputs=(raw_asset,'silver.'+dataset), limit_key='gridstatus',
                   max_attempts=3, retry={'initial_interval_seconds': 120, 'backoff_coefficient': 2, 'max_interval_seconds': 600})


def daily_task(name, c):
    slug = name + '_' + c['zone'].lower()
    dataset = 'power_prices__'+slug
    def run(ctx):
        day = date.fromisoformat(ctx.partition_key)
        pointer = ctx.resolve_input('silver.gridstatus_price_month__'+slug, day.replace(day=1).isoformat())
        if pointer is None:
            return [], [CheckResult('month_current', 'blocking', False, {})]
        path = absolute_path(ctx.lake_root, pointer['uri'])
        if sha256_file(path) != pointer['content_hash']:
            return [], [CheckResult('month_hash_matches', 'blocking', False, {})]
        df = pl.read_parquet(path).filter(pl.col('local_date') == day)
        expected = int((day_bounds(day,c['timezone'])[1]-day_bounds(day,c['timezone'])[0]).total_seconds()//3600)
        if df.height != expected:
            return [], [CheckResult('day_complete', 'blocking', False, {'rows':df.height,'expected':expected})]
        return [write_silver(ctx,df,dataset,'date')], [CheckResult('day_complete','blocking',True,{'rows':df.height})]
    return TaskDef('daily_'+name,run,asset_outputs=('silver.'+dataset,))


def sim_task(name,c):
    slug=name+'_'+c['zone'].lower()
    def run(ctx):
        pointer=ctx.resolve_input('silver.power_prices__'+slug,ctx.partition_key)
        if pointer is None:return [],[CheckResult('prices_current','blocking',False,{})]
        path=absolute_path(ctx.lake_root,pointer['uri'])
        if sha256_file(path)!=pointer['content_hash']:return [],[CheckResult('price_hash_matches','blocking',False,{})]
        prices=pl.read_parquet(path)
        day=date.fromisoformat(ctx.partition_key)
        a,b=day_bounds(day,c['timezone'])
        dispatch,daily,checks=run_day(prices,prices,representative_specs(),'perfect',day,int((b-a).total_seconds()//3600),[pointer['content_hash']])
        if any(not x.passed and x.severity=='blocking' for x in checks):return [],checks
        return [_write_gold(ctx,dispatch,'sim_dispatch__'+slug,'sim_dispatch-1',VERSION),
                _write_gold(ctx,daily,'sim_daily__'+slug,'sim_daily-2',VERSION)],checks
    return TaskDef('sim_'+name,run,asset_outputs=('gold.sim_dispatch__'+slug,'gold.sim_daily__'+slug))


def gridstatus_pipelines():
    cs=contracts()
    return [Pipeline('prices_gridstatus_monthly','UTC',tuple(monthly_task(k,c) for k,c in cs.items())),
            Pipeline('prices_gridstatus_daily','UTC',tuple(daily_task(k,c) for k,c in cs.items())),
            Pipeline('sim_gridstatus_daily','UTC',tuple(sim_task(k,c) for k,c in cs.items()))]
