"""Owner-run account preflight; one bounded query, no history or paid upgrades.

Usage: python scripts/gridstatus_preflight.py [--configure-budget]. Credentials
stay in environment. Account receipts stay on D in the ignored local_only tree.
"""
import argparse
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

from atlas_pipelines.cli import _load_dotenv
from atlas_pipelines.core.http import http_get, RateLimiter
from atlas_pipelines.sources.gridstatus.client import credential

root=Path(__file__).resolve().parents[1]
args=argparse.ArgumentParser()
args.add_argument('--configure-budget',action='store_true')
options=args.parse_args()
_load_dotenv(root/'.env',('GRID_STATUS','GRIDSTATUS_API_KEY'))
result=http_get('https://api.gridstatus.io/v1/api_usage',{},limiter=RateLimiter(6),
                headers={'x-api-key':credential()},secret_headers=('x-api-key',),max_bytes=1048576)
if result.status!=200:raise SystemExit(f'Account preflight HTTP {result.status}; no budget configured')
obj=json.loads(result.body)
out=root/'local_only/gridstatus'/datetime.now(timezone.utc).strftime('account-%Y%m%dT%H%M%SZ')
out.mkdir(parents=True,exist_ok=False)
(out/'usage.json').write_bytes(result.body)
limits=obj['limits'];used=obj['current_period_usage']
requests=limits['api_requests_limit']-used['total_requests']-1
rows=limits['api_rows_returned_limit']-used['total_api_rows_returned']
if requests<=0 or rows<=0:raise SystemExit('No positive bounded allowance; reconcile account')
config=dict(key='gridstatus',period_end=obj['current_usage_period_end'],requests=int(requests*.8),
            rows=int(rows*.8),spacing_seconds=max(10,1/limits['per_second_api_rate_limit'],
                 60/limits['per_minute_api_rate_limit'],3600/limits['per_hour_api_rate_limit']))
print(json.dumps({'plan':obj['plan_name'],'proposed_budget':config,'receipt':str(out)}))
if options.configure_budget:
    base=os.getenv('ATLAS_URL','http://127.0.0.1:8080').rstrip('/')
    if urlsplit(base).hostname not in ('127.0.0.1','localhost'):raise SystemExit('Atlas endpoint must be local')
    req=Request(base+'/request-budgets',data=json.dumps(config).encode(),headers={'Content-Type':'application/json'},method='POST')
    with urlopen(req,timeout=10) as resp: print(resp.read().decode())
