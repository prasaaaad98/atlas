"""Offline monthly hub spreads, native battery index and traceable internal report.

Reads current hash-verified daily assets only; missing inputs through the frozen
cutoff block publication. Months after the cutoff cannot be silently processed.
"""
from datetime import date, timedelta
from zoneinfo import ZoneInfo
import polars as pl
from atlas_pipelines.core.hashing import sha256_file
from atlas_pipelines.core.lake import absolute_path, attempt_dir, relative_uri, write_bytes_atomic
from atlas_pipelines.core.pipeline import Pipeline, TaskDef
from atlas_pipelines.core.task import CheckResult, Materialization
from atlas_pipelines.defs.eia import _write_gold
from atlas_pipelines.defs.gridstatus_prices import month_end
from atlas_pipelines.defs.sim_entsoe import representative_specs
from atlas_pipelines.sources.gridstatus.prices import contracts, day_bounds
from atlas_pipelines.sim import native_index, spreads

VERSION='gridstatus-analytics-1'


def monthly_task(name, c):
    specs=representative_specs()
    slug=name+'_'+c['zone'].lower()
    outputs=('spread_index__'+slug,'battery_index_monthly__'+slug,'report_battery__'+slug)
    def build(ctx):
        month=date.fromisoformat(ctx.partition_key)
        cutoff=date.fromisoformat(c['history_end'])
        if month.day!=1 or month<date.fromisoformat(c['history_start']) or month>cutoff:
            raise ValueError('month outside configured research history')
        end=min(month_end(month),cutoff+timedelta(days=1))
        trace=[]; spread_frames=[]; sim_frames=[]; checks=[]
        def read(asset,day):
            cur=ctx.resolve_input(asset,day.isoformat())
            if not cur: raise ValueError(f'missing {asset} {day}')
            path=absolute_path(ctx.lake_root,cur['uri'])
            if sha256_file(path)!=cur['content_hash']: raise ValueError(f'changed input {asset} {day}')
            trace.append(f'{asset} {day} {cur["content_hash"]}')
            return pl.read_parquet(path),cur
        try:
            day=month
            while day<end:
                prices,pointer=read('silver.power_prices__'+slug,day)
                for column,expected in (('market',c['canonical_market']),('zone',c['zone']),('currency',c['currency'])):
                    if set(prices[column])!={expected}:
                        raise ValueError(f'wrong price {column} {day}')
                sim,_=read('gold.sim_daily__'+slug,day)
                if set(sim['input_snapshot_ids'])!={pointer['content_hash']}:
                    raise ValueError(f'stale simulation input {day}')
                if set(sim['local_date'])!={day} or sim.height!=len(specs):
                    raise ValueError(f'incomplete simulation day {day}')
                a,b=day_bounds(day,c['timezone'])
                frame,day_checks=spreads.compute(prices,day,int((b-a).total_seconds()/3600),
                                                ZoneInfo(c['timezone']),pointer['uri'],pointer['content_hash'])
                if any(not x.passed for x in day_checks if x.severity=='blocking'):
                    raise ValueError(f'spread checks failed {day}')
                spread_frames.append(frame); sim_frames.append(sim)
                day+=timedelta(days=1)
            spread=pl.concat(spread_frames)
            index=native_index.build(pl.concat(sim_frames),c['canonical_market'],c['zone'],c['currency'],month,
                                     {s.spec_id:s.power_mw for s in specs})
        except ValueError as error:
            return [],[CheckResult('analytics_inputs_valid','blocking',False,{'error':str(error)})]
        checks=[CheckResult('analytics_inputs_valid','blocking',True,{'days':len(sim_frames)}),
                CheckResult('calendar_month_complete','warn',bool(index['complete'].all()),
                            {'days_included':len(sim_frames),'cutoff':str(cutoff)})]
        rows=['# '+name.upper()+' '+c['zone']+f' — {month:%Y-%m}',
              'Internal research. Day-ahead, perfect foresight, daily-reset battery trading margin.',
              'No forecast-based lower band is available. Fees, degradation and ancillary revenues are excluded.',
              f'Currency: {c["currency"]}. Price/spread units: {c["currency"]}/MWh. Index: {c["currency"]}/MW for this month.',
              '', '| Battery | Margin per MW | Days | Complete calendar month |', '|---|---:|---:|---|']
        for r in index.iter_rows(named=True):
            rows.append(f'| {r["spec_id"]} | {r["revenue_per_mw"]:.4f} | {r["days_included"]}/{r["days_in_month"]} | {r["complete"]} |')
        rows+=['','## Mean daily spreads ('+c['currency']+'/MWh)']
        for r in spread.group_by('product').agg(pl.col('spread_per_mwh').mean()).sort('product').iter_rows(named=True):
            rows.append(f'- {r["product"]}: {r["spread_per_mwh"]:.4f}')
        rows+=['','Partial months are not annualised. Independent ISO price reconciliation is pending.',
               '', '## Input lineage', '```', *trace, '```']
        path=attempt_dir(ctx.lake_root,'gold',outputs[2],'month',ctx.partition_key,ctx.attempt_id)/'report.md'
        write_bytes_atomic(path,('\n'.join(rows)+'\n').encode('utf-8'))
        mats=[_write_gold(ctx,spread,outputs[0],'spread_index-1',VERSION),
              _write_gold(ctx,index,outputs[1],native_index.VERSION,VERSION),
              Materialization('gold.'+outputs[2],ctx.partition_key,relative_uri(ctx.lake_root,path),index.height,
                              sha256_file(path),'battery-report-1',VERSION)]
        return mats,checks
    return TaskDef('analytics_'+name,build,asset_outputs=tuple('gold.'+x for x in outputs))


def analytics_pipelines():
    return [Pipeline('analytics_gridstatus_monthly','UTC',tuple(monthly_task(k,c) for k,c in contracts().items()))]
