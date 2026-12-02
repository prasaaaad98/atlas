"""Prospective US shadow runs: observed-before-start inputs, immutable forecasts.

Atlas calls these local-compute tasks under a gate-closure deadline (late_policy
cancel). Late starts/finishes also block in-task; scoring reuses
the battery harness. Historical training vintages remain explicitly research.
"""
import json
from datetime import date,datetime,timezone
from pathlib import Path
import polars as pl
from atlas_pipelines.core.config import REPO_ROOT
from atlas_pipelines.core.hashing import sha256_file
from atlas_pipelines.core.pipeline import Pipeline,TaskDef
from atlas_pipelines.core.task import CheckResult
from atlas_pipelines.defs.eia import _write_gold
from atlas_pipelines.defs.shadow_entsoe import make_score_task
from atlas_pipelines.forecast import shadow
from atlas_pipelines.forecast.availability import as_of_for
from atlas_pipelines.forecast.base import naive_models
from atlas_pipelines.forecast.models.lear import LEAR
from atlas_pipelines.forecast.us import USReader
from atlas_pipelines.forecast.us_calibration import Calibrated

def calibration(market):
    entry=json.loads((REPO_ROOT/'config/forecast/us_shadow.json').read_text())[market.id]
    path=REPO_ROOT/entry['path']
    if sha256_file(path)!=entry['hash']: raise ValueError('calibration artifact hash mismatch')
    meta=json.loads(path.read_text())
    if meta['market']!=market.id or meta['currency']!='USD': raise ValueError('calibration identity mismatch')
    return meta['models']['lear'],entry['hash']

def forecast_task(market,eia,*,now=lambda:datetime.now(timezone.utc)):
    zone=market.zones[0]; out=f'forecasts__{market.id}_{zone.lower()}'
    def run(ctx):
        day=date.fromisoformat(ctx.partition_key); started=now()
        if ctx.resolve_input('gold.'+out,ctx.partition_key):
            return [],[CheckResult('not_already_forecast','blocking',False,{})]
        if started>=as_of_for(market,day):
            return [],[CheckResult('before_gate_closure','blocking',False,{'started':started.isoformat()})]
        # Cache current pointers for a consistent per-attempt snapshot.
        pointers={}
        def resolve(asset,key):
            if (asset,key) not in pointers: pointers[asset,key]=ctx.resolve_input(asset,key)
            return pointers[asset,key]
        reader=USReader(ctx.lake_root,market,zone,eia,resolve=resolve,observation_cutoff=started)
        try:
            artifact,digest=calibration(market)
            models=[naive_models()[0],LEAR(windows=[365]),Calibrated(LEAR(windows=[365]),artifact)]
            frame,info=shadow.forecast_day(market,zone,day,reader,models,started,train_days=365)
        except (ValueError,OSError) as error:
            return [],[CheckResult('us_shadow_inputs','blocking',False,{'error':str(error)})]
        finished=now()
        checks=[CheckResult('before_gate_closure','blocking',finished<as_of_for(market,day),
                            {'started':started.isoformat(),'finished':finished.isoformat(),'gate':info['as_of']}),
                CheckResult('models_complete','blocking',all(v=='ok' for v in info['models'].values()) and len(info['models'])==3,info['models']),
                CheckResult('inputs_present','warn',not info['missing_inputs'],{'missing':info['missing_inputs']}),
                CheckResult('observed_before_start','blocking',True,{'reads':info['reads']})]
        if any(c.severity=='blocking' and not c.passed for c in checks): return [],checks
        frame=frame.with_columns((pl.col('model_version')+'|cal='+digest).alias('model_version'))
        # The separate evidence asset preserves input pointers and feature coverage
        # without changing the shared forecast schema used by European models.
        evidence=pl.DataFrame({'market':[market.id],'zone':[zone],'currency':['USD'],
              'delivery_date':[day],'started_at':[started],'finished_at':[finished],
              'calibration_hash':[digest],'training_mode':['revised_price_research'],
              'missing_inputs':[json.dumps(info['missing_inputs'])],
              'input_pointers':[json.dumps([{'asset':a,'partition':k,'pointer':v} for (a,k),v in pointers.items()])],
              'live_reads':[json.dumps(info['reads'])]})
        return [_write_gold(ctx,frame,out,'forecasts-1','us-shadow-1'),
                _write_gold(ctx,evidence,'us_shadow_evidence__'+market.id+'_'+zone.lower(),'us-shadow-evidence-1','us-shadow-1')],checks
    return TaskDef('forecast_'+market.id,run,asset_outputs=('gold.'+out,'gold.us_shadow_evidence__'+market.id+'_'+zone.lower()),max_attempts=1)

def gate_deadline(market):
    """Atlas deadline at D-1 gate closure (registry gate_closure_local), as an
    offset from the local partition start. Exact on DST days because US clock
    changes happen at 02:00 local, never between D-1 gate closure and D 00:00.
    late_policy cancel: a run that cannot start before the gate is cancelled and
    recorded as a deadline miss; the in-task gate checks stay authoritative."""
    hh,mm=map(int,market.product('DAM').gate_closure_local.split(':'))
    return {'relative_to':'partition_start','offset_minutes':-(24*60-(hh*60+mm)),'late_policy':'cancel'}

def us_shadow_pipelines(registry):
    out=[]
    for key in ('ercot','pjm'):
        if key not in registry or 'us_ba' not in registry: continue
        m=registry[key]; z=m.zones[0]; hh,mm=map(int,m.product('DAM').gate_closure_local.split(':'))
        out.append(Pipeline('shadow_'+key+'_daily',m.timezone,(forecast_task(m,registry['us_ba']),),
                    deadline=gate_deadline(m),
                    freshness={f'gold.forecasts__{key}_{z.lower()}':{'deadline_cron':f'{mm} {hh} * * *','tz':m.timezone,
                               'expected_partition_offset':1,'severity':'page'}},
                    description='Prospective US research forecasts; late runs block, no backfill'))
        out.append(Pipeline('shadow_score_'+key+'_daily',m.timezone,
                    (make_score_task(m,z,model_ids=['naive_persistence','lear','lear_cal']),),
                    description='US native-USD shadow settlements and explicit misses'))
    return out
