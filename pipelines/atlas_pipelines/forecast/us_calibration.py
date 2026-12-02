"""Chronological US interval diagnostics; preserve medians, never fit on test errors.

Called by us_calibrate.py and prospective shadow wrappers. Conformity scores use
out-of-sample forecast errors; no exchangeability/coverage guarantee is claimed.
"""
from datetime import date
import numpy as np
import polars as pl
from atlas_pipelines.forecast.models.cqr import conformal_adjustment
from atlas_pipelines.forecast.base import PriceModel, QuantileForecast, QUANTILES

PAIRS=((25,75),(10,90),(5,95))
QCOLS=['q05','q10','q25','q50','q75','q90','q95']

def fit_offsets(frame, cutoff):
    if frame.is_empty() or max(frame['delivery_date'])>=cutoff:
        raise ValueError('calibration must precede cutoff')
    if frame.unique(['zone','model_id','interval_start_utc']).height!=frame.height:
        raise ValueError('duplicate calibration intervals')
    if len(set(frame['zone']))!=1 or len(set(frame['model_id']))!=1:
        raise ValueError('calibrate one zone/model at a time')
    if not np.isfinite(frame.select(QCOLS+['actual']).to_numpy()).all():
        raise ValueError('calibration values must be finite')
    if frame['delivery_date'].n_unique()<30: raise ValueError('need 30 calibration days')
    offsets={}
    for lo,hi in PAIRS:
        scores=np.maximum(frame[f'q{lo:02d}'].to_numpy()-frame['actual'].to_numpy(),
                          frame['actual'].to_numpy()-frame[f'q{hi:02d}'].to_numpy())
        offsets[str(lo)]=max(0.,conformal_adjustment(scores,2*lo/100))
    return dict(cutoff=str(cutoff),zone=frame['zone'][0],model_id=frame['model_id'][0],
                days=frame['delivery_date'].n_unique(),rows=frame.height,offsets=offsets)

def adjusted(values, offsets):
    out=np.array(values,dtype=float,copy=True)
    if not np.isfinite(out).all(): raise ValueError('forecast must be finite')
    # Expand from the median outward so enforcing nesting never moves the median.
    for lo,hi in PAIRS:
        a=float(offsets[str(lo)])
        if not np.isfinite(a) or a<0: raise ValueError('invalid calibration offset')
        li=QUANTILES.index(lo/100); ui=QUANTILES.index(hi/100)
        out[:,li]=np.minimum(out[:,li]-a,out[:,li+1])
        out[:,ui]=np.maximum(out[:,ui]+a,out[:,ui-1])
    return out

def apply_offsets(frame, artifact):
    if frame.is_empty() or min(frame['delivery_date'])<date.fromisoformat(artifact['cutoff']):
        raise ValueError('calibration/test overlap')
    if set(frame['zone'])!={artifact['zone']} or set(frame['model_id'])!={artifact['model_id']}:
        raise ValueError('calibration identity mismatch')
    vals=adjusted(frame.select(QCOLS).to_numpy(),artifact['offsets'])
    return frame.with_columns([pl.Series(c,vals[:,i]) for i,c in enumerate(QCOLS)])

class Calibrated(PriceModel):
    def __init__(self,base,artifact):
        if base.model_id!=artifact['model_id']: raise ValueError('calibration model mismatch')
        self.base,self.artifact=base,artifact
        self.model_id=base.model_id+'_cal'
    def fit(self,train):
        self.base.fit(train)
        return self
    def predict(self,features,quantiles=QUANTILES):
        if min(features['delivery_date'])<date.fromisoformat(self.artifact['cutoff']):
            raise ValueError('calibration/test overlap')
        if set(features['zone'])!={self.artifact['zone']}: raise ValueError('calibration zone mismatch')
        fc=self.base.predict(features)
        return QuantileForecast(fc.interval_start_utc,adjusted(fc.values,self.artifact['offsets']),fc.quantiles,fc.crossing_rate_raw)
