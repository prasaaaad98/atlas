"""Freeze 2024 error offsets and evaluate 2025; all inputs local, no source calls.

Produces an immutable research directory, never overwrites baseline forecasts.
2025 was previously inspected; this diagnostic is not a fresh selection holdout.
"""
import argparse
import json
from datetime import date,datetime,timezone
from pathlib import Path
import numpy as np
import polars as pl
from atlas_pipelines.core.config import REPO_ROOT
from atlas_pipelines.core.hashing import sha256_file
from atlas_pipelines.forecast.us_calibration import fit_offsets,apply_offsets

def read_run(path,market,first,last):
    meta=json.loads((path/'manifest.json').read_text())
    if not meta['complete'] or meta['skipped'] or meta['market']!=market or meta['currency']!='USD':
        raise ValueError('incomplete or wrong calibration/evaluation run')
    if (meta['first'],meta['last'])!=(first,last): raise ValueError('unexpected study period')
    files=sorted(path.glob('f*-forecasts.parquet'))
    return pl.concat([pl.read_parquet(p) for p in files]),{str(p):sha256_file(p) for p in files}

def main():
    p=argparse.ArgumentParser(); p.add_argument('--market',choices=['ercot','pjm'],required=True)
    p.add_argument('--calibration',type=Path,required=True); p.add_argument('--evaluation',type=Path,required=True)
    a=p.parse_args()
    calibration,ch=read_run(a.calibration,a.market,'2024-10-01','2024-12-31')
    evaluation,eh=read_run(a.evaluation,a.market,'2025-01-01','2025-12-31')
    artifacts={}; results=[]; frames=[]
    for mid in sorted(calibration['model_id'].unique()):
        c=calibration.filter(pl.col('model_id')==mid); e=evaluation.filter(pl.col('model_id')==mid)
        artifact=fit_offsets(c,date(2025,1,1)); adjusted=apply_offsets(e,artifact)
        assert adjusted['q50'].equals(e['q50'])
        artifacts[mid]=artifact; frames.append(adjusted)
        for label,frame in [('raw',e),('calibrated',adjusted)]:
            y=frame['actual'].to_numpy()
            row=dict(model_id=mid,variant=label,rows=frame.height,currency='USD')
            for lo,hi in [(5,95),(25,75)]:
                l=frame[f'q{lo:02d}'].to_numpy(); u=frame[f'q{hi:02d}'].to_numpy(); alpha=2*lo/100
                row[f'coverage{hi-lo}']=float(np.mean((l<=y)&(y<=u)))
                row[f'width{hi-lo}_usd_mwh']=float(np.mean(u-l))
                row[f'interval_score{hi-lo}']=float(np.mean(u-l+2/alpha*np.maximum(l-y,0)+2/alpha*np.maximum(y-u,0)))
            results.append(row)
    out=REPO_ROOT/'reports/forecast/us_calibration'/f'{a.market}-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}'
    out.mkdir(parents=True,exist_ok=False)
    pl.concat(frames).write_parquet(out/'forecasts.parquet')
    pl.DataFrame(results).write_parquet(out/'metrics.parquet')
    meta=dict(market=a.market,currency='USD',calibration_first='2024-10-01',calibration_last='2024-12-31',
              evaluation_first='2025-01-01',evaluation_last='2025-12-31',models=artifacts,input_hashes=ch|eh,
              medians_unchanged=True,live_track_record=False,method='nonnegative prequential conformity offsets',
              limitations=['Serial dependence and drift: nominal coverage is not guaranteed',
                           '2025 baseline already inspected; no tuning using its errors',
                           'Fixed 2024 offsets may be stale for live use; retain raw comparator'])
    (out/'calibration.json').write_text(json.dumps(meta,indent=2))
    (out/'results.json').write_text(json.dumps(results,indent=2))
    print(json.dumps({'output':str(out),'results':results}))

if __name__=='__main__': main()
