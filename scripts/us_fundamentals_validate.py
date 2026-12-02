"""Audit observed feature coverage and run paired ablation only with enough days.

No downloads. Backfilled observations never become eligible before their actual
fetch. Missing history yields pending status, not invented performance evidence.
"""
import argparse,json,os
from datetime import date,datetime,timedelta,timezone
import polars as pl
from atlas_pipelines.cli import atlas_pointers
from atlas_pipelines.core.config import REPO_ROOT
from atlas_pipelines.core.markets import load_registry
from atlas_pipelines.forecast.us import USReader,EXTRA_FEATURES
from atlas_pipelines.forecast.models.lgbm_q import LGBMQuantile,FEATURES
from atlas_pipelines.forecast.walkforward import run_fold,scorecard
from atlas_pipelines.forecast.folds import make_folds
from atlas_pipelines.defs.sim_entsoe import representative_specs
from atlas_pipelines.worker import AtlasClient,urllib_send

def eligibility(frame):
    return all(c in frame.columns and not frame[c].null_count() and frame[c].is_finite().all() for c in EXTRA_FEATURES)

def main():
    p=argparse.ArgumentParser();p.add_argument('--market',choices=['ercot','pjm'],required=True)
    p.add_argument('--from',dest='first',default='2026-10-01');p.add_argument('--to',dest='last',required=True)
    a=p.parse_args(); first=date.fromisoformat(a.first); last=date.fromisoformat(a.last)
    if last>=datetime.now(timezone.utc).date(): raise ValueError('audit only completed delivery dates')
    if first>last: raise ValueError('reversed date range')
    reg=load_registry(REPO_ROOT/'config/markets');m=reg[a.market];z=m.zones[0]
    client=AtlasClient(urllib_send(os.getenv('ATLAS_URL','http://127.0.0.1:8080')))
    pointers=atlas_pointers(client,('silver.power_prices__'+m.id+'_','silver.demand__us_ba_','silver.generation__us_ba_','silver.generation_vintages__us_ba_'))
    index={(v['asset_key'],v['partition_key']):v for v in pointers}
    # Match the production worker's Atlas-only resolution. Legacy local-runner
    # samples are not available to that worker and must not inflate readiness.
    reader=USReader('lake',m,z,reg['us_ba'],resolve=lambda asset,key:index.get((asset,key)))
    records=[]; eligible=[]; d=first
    while d<=last:
        got=reader.day_data(d)
        ok=got is not None and eligibility(got[0])
        records.append({'date':str(d),'eligible':bool(ok),'missing':reader.feature_audit.get(str(d),{}).get('missing',['prices'])})
        if ok: eligible.append(d)
        d+=timedelta(days=1)
    # Require one contiguous window, so both arms have identical complete training
    # and scoring days and failures cannot disappear through date selection.
    windows=[d for d in eligible if all(d-timedelta(days=k) in eligible for k in range(120))]
    out=REPO_ROOT/'reports/forecast/us_fundamentals'/f'{m.id}-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}'
    out.mkdir(parents=True,exist_ok=False)
    meta=dict(market=m.id,zone=z,currency='USD',first=str(first),last=str(last),eligible_days=len(eligible),
              required_training_days=90,required_evaluation_days=30,status='pending_observed_history',catalog='atlas_current',
              records=records,limitations=['Point-in-time fundamentals; price history still revised research',
                                         '90/30 days is an initial diagnostic threshold, not proof of generalisation'])
    if windows:
        end=windows[-1]; start=end-timedelta(days=29)
        baseline=LGBMQuantile(seed=0,rounds=100,feature_names=FEATURES);baseline.model_id='lgbm_price_calendar'
        augmented=LGBMQuantile(seed=0,rounds=100,feature_names=FEATURES+EXTRA_FEATURES);augmented.model_id='lgbm_with_fundamentals'
        specs=representative_specs()
        res=run_fold([baseline,augmented],make_folds(start,end,1)[0],reader.day_data,specs,m,z,train_days=90,retrain_every=7)
        res.eval_daily.write_parquet(out/'metrics.parquet');res.sim_daily.write_parquet(out/'simulations.parquet')
        meta.update(status='evaluated' if not res.skipped else 'incomplete',skipped=res.skipped,evaluation_first=str(start),evaluation_last=str(end))
    (out/'coverage.json').write_text(json.dumps(meta,indent=2))
    (out/'input-pointers.json').write_text(json.dumps(pointers,indent=2))
    (out/'feature-audit.json').write_text(json.dumps(reader.feature_audit,indent=2))
    print(json.dumps({k:v for k,v in meta.items() if k!='records'}));print(out)

if __name__=='__main__':main()
