"""Serve completed US research scorecards with explicit USD and vintage limits.

Called only by the internal API. Incomplete runs are withheld; identity and
currency errors block rather than mixing US studies with European scorecards.
"""
import json
from pathlib import Path
import polars as pl


def reports(root,zone):
    out=[]
    for path in sorted(Path(root).glob('*/manifest.json'),reverse=True):
        meta=json.loads(path.read_text(encoding='utf-8'))
        if meta.get('zone')!=zone or meta.get('complete') is not True: continue
        df=pl.read_parquet(path.parent/'scorecard.parquet')
        if meta.get('currency')!='USD' or set(df['currency'])!={'USD'} or set(df['zone'])!={zone}:
            raise ValueError('US scorecard currency/identity mismatch')
        if set(df['market'])!={meta['market']} or any('_eur_' in c for c in df.columns):
            raise ValueError('US scorecard market/units mismatch')
        out.append(dict(run=path.parent.name,metadata=meta,rows=json.loads(df.write_json()),publishable=False))
    return out
