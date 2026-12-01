"""Read-only status of daily US schedules, current price receipts and freshness.

Calls local Atlas only. Run this before relying on the latest day; catalog/UI
snapshots may lag current pointers until explicitly refreshed.
"""
import json
import os
from pathlib import Path
from datetime import datetime, timezone
import polars as pl
from atlas_pipelines.core.hashing import sha256_file
from atlas_pipelines.core.lake import absolute_path
from atlas_pipelines.sources.gridstatus.prices import contracts
from atlas_pipelines.worker import AtlasClient, urllib_send

if __name__ == '__main__':
    client = AtlasClient(urllib_send(os.getenv('ATLAS_URL','http://127.0.0.1:8080')))
    lake = os.getenv('LAKE_ROOT','lake')
    status,assets = client.call('GET','/assets')
    if status != 200: raise SystemExit(f'Atlas assets HTTP {status}')
    result = {'checked_at':datetime.now(timezone.utc).isoformat(),'markets':{}}
    for name,c in contracts().items():
        pipeline = 'live_gridstatus_'+name+'_daily'
        code,schedule = client.call('GET',f'/pipelines/{pipeline}/schedule')
        if code != 200: raise SystemExit(f'{pipeline} schedule HTTP {code}')
        asset = 'gold.price_observations__'+name+'_'+c['zone'].lower()
        code,parts = client.call('GET',f'/assets/{asset}/partitions?limit=20000')
        if code != 200: raise SystemExit(f'{asset} HTTP {code}')
        valid = sorted((p for p in parts or [] if p.get('current')),key=lambda p:p['partition_key'])
        latest = None
        if valid:
            pointer = valid[-1]['current']
            path = absolute_path(lake,pointer['uri'])
            if sha256_file(path) != pointer['content_hash']: raise SystemExit(f'{name} receipt hash mismatch')
            latest = json.loads(pl.read_parquet(path).write_json())[0]
        result['markets'][name] = dict(schedule=schedule,complete_days=len(valid),latest_observation=latest,
            assets=[a for a in assets if name+'_'+c['zone'].lower() in a['key'] and not a['key'].startswith('bronze.')])
    out = Path('local_only/gridstatus')/datetime.now(timezone.utc).strftime('live-status-%Y%m%dT%H%M%SZ.json')
    out.parent.mkdir(parents=True,exist_ok=True)
    out.write_text(json.dumps(result,indent=2)+'\n',encoding='utf-8')
    print(json.dumps(result,indent=2))
    print(f'Receipt: {out}')
