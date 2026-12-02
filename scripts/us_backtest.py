"""Reproducible native-USD research evaluation over current verified hub prices.

No provider requests. Fits on earlier dates only; every skipped day is reported.
Historical revised-price availability is assumed, fundamentals are observed-only.
Writes isolated reports, never changes live forecasts or audited battery indices.
"""
import argparse
import json
import os
import platform
import time
from datetime import date, datetime, timezone
from pathlib import Path
import polars as pl
import yaml
from atlas_pipelines.cli import atlas_pointers
from atlas_pipelines.core.config import REPO_ROOT
from atlas_pipelines.core.hashing import sha256_file
from atlas_pipelines.core.markets import load_registry
from atlas_pipelines.defs.sim_entsoe import representative_specs
from atlas_pipelines.forecast.base import naive_models
from atlas_pipelines.forecast.folds import make_folds
from atlas_pipelines.forecast.models.lear import LEAR
from atlas_pipelines.forecast.models.lgbm_q import LGBMQuantile, FEATURES
from atlas_pipelines.forecast.us import USReader, EXTRA_FEATURES
from atlas_pipelines.forecast.walkforward import run_fold, scorecard
from atlas_pipelines.worker import AtlasClient, urllib_send


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--market',choices=['ercot','pjm'],required=True)
    parser.add_argument('--from',dest='start')
    parser.add_argument('--to',dest='end')
    parser.add_argument('--lake',default='lake')
    args=parser.parse_args()
    settings_path=REPO_ROOT/'config/forecast/us.yaml'
    settings=yaml.safe_load(settings_path.read_text())
    first=date.fromisoformat(args.start or settings['evaluation_start'])
    last=date.fromisoformat(args.end or settings['evaluation_end'])
    if last<first: raise ValueError('reversed evaluation range')
    reg=load_registry(REPO_ROOT/'config/markets'); market=reg[args.market]; zone=market.zones[0]
    stamp=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    out=REPO_ROOT/'reports/forecast/us_backtests'/f'{args.market}-{first}-{last}-{stamp}'
    out.mkdir(parents=True,exist_ok=False)
    client=AtlasClient(urllib_send(os.getenv('ATLAS_URL','http://127.0.0.1:8080')))
    prefixes=('silver.power_prices__'+args.market+'_','silver.demand__us_ba_',
              'silver.generation__us_ba_','silver.generation_vintages__us_ba_','gold.price_observations__'+args.market+'_')
    pointers=atlas_pointers(client,prefixes)
    reader=USReader(args.lake,market,zone,reg['us_ba'],index={(p['asset_key'],p['partition_key']):p for p in pointers})
    (out/'input-pointers.json').write_text(json.dumps(pointers,indent=2),encoding='utf-8')
    specs=representative_specs()
    folds=make_folds(first,last,min(settings['folds'],(last-first).days+1))
    all_cards=[]; skipped=[]; start=time.monotonic()
    for fold in folds:
        models=naive_models()+[LEAR(windows=settings['lear_windows']),
                  LGBMQuantile(seed=settings['seed'],rounds=settings['lgbm_rounds'],feature_names=FEATURES+EXTRA_FEATURES)]
        print(f'{args.market} {fold.name}: {fold.test_first}..{fold.test_last}',flush=True)
        result=run_fold(models,fold,reader.day_data,specs,market,zone,train_days=settings['training_days'],
                        retrain_every=settings['retrain_days'],run_kind='us_revised_price_research')
        if result.sim_daily.is_empty() or set(result.sim_daily['currency'])!={'USD'}:
            raise ValueError('missing/non-USD simulation results')
        # The shared legacy scorecard computes native amounts but names them EUR.
        # US outputs rename those fields; no FX conversion is performed.
        card=scorecard(result,{s.spec_id:s.power_mw for s in specs},'naive_persistence')
        card=card.rename({c:c.replace('_eur_','_usd_') for c in card.columns if '_eur_' in c})
        card=card.with_columns(pl.lit('USD').alias('currency'),pl.lit(market.id).alias('market'),
                              pl.lit('revised_price_research').alias('availability_mode'))
        all_cards.append(card); skipped+=result.skipped
        for name,frame in [('forecasts',result.forecasts),('metrics',result.eval_daily),('simulations',result.sim_daily)]:
            frame.write_parquet(out/f'{fold.name}-{name}.parquet')
        print(f'{fold.name}: scored {result.eval_daily.height} model-days; skipped {len(result.skipped)}',flush=True)
    combined=pl.concat(all_cards,how='diagonal_relaxed')
    combined.write_parquet(out/'scorecard.parquet')
    (out/'feature-audit.json').write_text(json.dumps(reader.feature_audit,indent=2),encoding='utf-8')
    meta=dict(market=market.id,zone=zone,currency='USD',first=str(first),last=str(last),settings=settings,
              settings_hash=sha256_file(settings_path),market_config_hash=sha256_file(market.source_file),
              duration_seconds=time.monotonic()-start,platform=platform.platform(),skipped=skipped,
              live_track_record=False,complete=not skipped,availability_mode='revised_price_research',
              limitations=['Revised historical price vintages; assumed historical availability',
                           'Fundamentals used only if observed before historical as_of; coverage may be zero',
                           'Daily reset, price taker; no fees, degradation or ancillary markets',
                           'LEAR/naive ranges use in-sample residuals; coverage must be assessed out of sample'])
    (out/'manifest.json').write_text(json.dumps(meta,indent=2),encoding='utf-8')
    (out/'report.md').write_text(f'# {market.id.upper()} {zone} research backtest\n\nUSD. {first}..{last}.\n\n'
        +'\n'.join('- '+x for x in meta['limitations'])+'\n\n'+str(combined)+'\n',encoding='utf-8')
    print(json.dumps({'output':str(out),'seconds':meta['duration_seconds'],'skipped':len(skipped)}),flush=True)


if __name__=='__main__': main()
