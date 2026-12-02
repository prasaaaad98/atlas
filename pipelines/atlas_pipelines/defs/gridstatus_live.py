"""Bounded live US hub DAGs called by Atlas's timezone-aware scheduler.

Only complete days advance silver. Retries preserve raw evidence and consume
the shared request quota. Live spreads never collide with historical months.
Observation timestamps are receipt times, not claims of first publication.
Observations are append-only per day: a re-fetch adds a row and never replaces the
first receipt, so readers can find when the current price values were first seen.
"""
import json
from dataclasses import replace
from datetime import date, datetime, time, timedelta, timezone
from zoneinfo import ZoneInfo
import polars as pl
from atlas_pipelines.core.hashing import sha256_file
from atlas_pipelines.core.lake import absolute_path
from atlas_pipelines.core.pipeline import Pipeline, TaskDef
from atlas_pipelines.core.task import CheckResult, RetryableTaskError
from atlas_pipelines.defs.eia import _write_gold
from atlas_pipelines.defs.gridstatus_prices import sim_task, write_silver
from atlas_pipelines.sources.adapter import write_bronze
from atlas_pipelines.sources.gridstatus import client
from atlas_pipelines.sources.gridstatus.prices import contracts, day_bounds, parse_day, price_values_hash
from atlas_pipelines.sim import spreads

VERSION = 'gridstatus-live-1'


def fetch_task(name, c, now=lambda: datetime.now(timezone.utc)):
    slug = name + '_' + c['zone'].lower()
    ops = c['operations']
    def run(ctx):
        day = date.fromisoformat(ctx.partition_key)
        if not date.fromisoformat(ops['start']) <= day <= now().astimezone(ZoneInfo(c['timezone'])).date()+timedelta(days=1):
            raise ValueError('day outside live delivery range')
        a,b = day_bounds(day,c['timezone'])
        hours = int((b-a).total_seconds()/3600)
        bound = hours+1
        result = client.fetch(c['dataset'], dict(start_time=a.isoformat(),end_time=b.isoformat(),
                              filter_column='location',filter_value=c['location'],filter_operator='=',
                              limit=bound,page_size=bound,return_format='json'),bound)
        observed = now()
        bronze = write_bronze(ctx,source='gridstatus',dataset='live_day_ahead__'+slug,partition_field='date',
                              filename='response.json',data=result.body,fetched_at=observed,
                              source_url=result.url_redacted,http_status=result.status,code_version=VERSION)
        mats,checks = [bronze.materialization],list(bronze.checks)
        def retry(kind):
            raise RetryableTaskError(kind,'Grid Status daily response not ready; bounded retry',
                                     retry_after_s=max(ops['retry_seconds'],result.retry_after_s or 0),
                                     materializations=mats,checks=checks)
        if result.outcome == 'unknown': retry('network')
        if result.status == 429: retry('rate_limited')
        if result.status is not None and result.status >= 500: retry('server_error')
        if result.status != 200: return mats,checks
        try:
            obj = json.loads(result.body)
            if obj.get('meta',{}).get('hasNextPage') is not False:
                raise ValueError('pagination incomplete')
            rows = obj.get('data')
            if isinstance(rows,list) and len(rows) < hours:
                checks.append(CheckResult('complete_price_day','blocking',False,{'rows':len(rows),'expected':hours}))
                retry('source_not_ready')
            prices = parse_day(result.body,c,day,bronze.materialization.uri)
        except (ValueError,KeyError,TypeError) as error:
            return mats,checks+[CheckResult('complete_price_day','blocking',False,{'error':str(error)})]
        nominal = datetime.combine(day-timedelta(days=1),time.fromisoformat(ops['nominal_publication_local']),
                                   ZoneInfo(c['timezone'])).astimezone(timezone.utc)
        observation = pl.DataFrame(dict(market=[c['canonical_market']],zone=[c['zone']],local_date=[day],
                               nominal_publication_at=[nominal],observed_at=[observed],rows=[prices.height],
                               observation_kind=['complete_response_received'],source_hash=[bronze.materialization.content_hash],
                               source_uri=[bronze.materialization.uri],prices_hash=[price_values_hash(prices)]))
        previous = ctx.resolve_input('gold.price_observations__'+slug,ctx.partition_key)
        if previous:
            path = absolute_path(ctx.lake_root,previous['uri'])
            if sha256_file(path) != previous['content_hash']:
                return mats,checks+[CheckResult('observations_hash_matches','blocking',False,{'uri':previous['uri']})]
            # Older rows may predate source_uri/prices_hash: kept, but never used as evidence.
            observation = pl.concat([pl.read_parquet(path),observation],how='diagonal_relaxed').sort('observed_at')
        mats += [write_silver(ctx,prices,'power_prices__'+slug,'date'),
                 _write_gold(ctx,observation,'price_observations__'+slug,'price-observation-2',VERSION)]
        return mats,checks+[CheckResult('complete_price_day','blocking',True,{'rows':prices.height}),
                           CheckResult('publication_observed','warn',True,{'observed_at':observed.isoformat(),
                                       'nominal_publication_at':nominal.isoformat(),'hosted_publication_time_known':False,
                                       'observations':observation.height})]
    return TaskDef('fetch_'+name,run,asset_outputs=('bronze.gridstatus_live_day_ahead__'+slug,
                   'silver.power_prices__'+slug,'gold.price_observations__'+slug),limit_key='gridstatus',
                   max_attempts=ops['max_attempts'],retry={'initial_interval_seconds':ops['retry_seconds'],
                   'backoff_coefficient':1,'max_interval_seconds':ops['retry_seconds']})


def spread_task(name,c):
    slug = name+'_'+c['zone'].lower()
    dataset = 'spread_index__live_'+slug
    def run(ctx):
        p = ctx.resolve_input('silver.power_prices__'+slug,ctx.partition_key)
        if not p: return [],[CheckResult('prices_current','blocking',False,{})]
        path = absolute_path(ctx.lake_root,p['uri'])
        if sha256_file(path) != p['content_hash']: return [],[CheckResult('price_hash_matches','blocking',False,{})]
        day = date.fromisoformat(ctx.partition_key)
        a,b = day_bounds(day,c['timezone'])
        df,checks = spreads.compute(pl.read_parquet(path),day,int((b-a).total_seconds()/3600),
                                    ZoneInfo(c['timezone']),p['uri'],p['content_hash'])
        if any(not x.passed and x.severity=='blocking' for x in checks): return [],checks
        return [_write_gold(ctx,df,dataset,'spread_index-1',VERSION)],checks
    return TaskDef('spreads_'+name,run,deps=('fetch_'+name,),asset_outputs=('gold.'+dataset,))


def live_pipelines():
    result=[]
    for name,c in contracts().items():
        ops=c['operations']
        if date.fromisoformat(ops['start']) != date.fromisoformat(c['history_end'])+timedelta(days=1):
            raise ValueError('live scope must start immediately after frozen history')
        fetch=fetch_task(name,c)
        tasks=(fetch,replace(sim_task(name,c),deps=(fetch.name,)),spread_task(name,c))
        assets=[a for t in tasks for a in t.asset_outputs if not a.startswith('bronze.')]
        freshness={a:dict(deadline_cron=ops['freshness_cron'],tz=c['timezone'],
                          expected_partition_offset=1,severity='warn') for a in assets}
        result.append(Pipeline('live_gridstatus_'+name+'_daily',c['timezone'],tasks,freshness=freshness,
                               description='Bounded hosted DA ingestion and daily battery studies; internal'))
    return result
