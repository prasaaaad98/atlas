"""Offline real-fixture pilot: month integrity, daily prices and battery studies.

Calls the production parser and simulator; never fetches, and never publishes into
the operational catalog. Writes a new report directory on D for every invocation.
"""
import json
from dataclasses import asdict
from datetime import date, datetime, timezone
from pathlib import Path

from atlas_pipelines.defs.gridstatus_prices import daily_frames
from atlas_pipelines.defs.sim_entsoe import representative_specs
from atlas_pipelines.sources.gridstatus.prices import contracts
from atlas_pipelines.sim.run import run_day

root=Path(__file__).resolve().parents[1]
fixtures=root/'local_only/gridstatus/20261130T140941Z'
out=root/'local_only/gridstatus'/datetime.now(timezone.utc).strftime('pilot-%Y%m%dT%H%M%SZ')
out.mkdir(parents=True,exist_ok=False)
summary=[]
for market,c in contracts().items():
    path=fixtures/f'datasets__{c["dataset"]}__query.json'
    frames=daily_frames(path.read_bytes(),c,date(2026,11,1),date(2026,11,30),str(path.relative_to(root)))
    assert len(frames)==29 and sum(f.height for f in frames)==697
    for prices in frames:
        day=prices['local_date'][0]
        if day<date(2026,11,23):continue
        dispatch,daily,checks=run_day(prices,prices,representative_specs(),'perfect',day,prices.height,[str(path.relative_to(root))])
        if any(not c.passed for c in checks if c.severity=='blocking'):raise RuntimeError('simulation check failed')
        prices.write_parquet(out/f'{market}-{day}-prices.parquet')
        daily.write_parquet(out/f'{market}-{day}-sim-daily.parquet')
        dispatch.write_parquet(out/f'{market}-{day}-dispatch.parquet')
        summary.append(dict(market=market,day=str(day),intervals=prices.height,battery_results=daily.height,
                            currency='USD',checks=[asdict(c) for c in checks]))
(out/'summary.json').write_text(json.dumps(summary,indent=2),encoding='utf-8')
print(json.dumps({'report':str(out),'hub_days':len(summary),'battery_days':sum(x['battery_results'] for x in summary),'status':'passed'}))
