"""Audit current Grid Status daily assets, preserving an explicit gap report.

Owner-run after daily/simulation stages; only talks to local Atlas and reads lake
files. Exact dates and hashes are checked, never inferred from backfill status.
"""
import argparse
import json
import os
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import polars as pl

from atlas_pipelines.core.hashing import sha256_file
from atlas_pipelines.core.lake import absolute_path
from atlas_pipelines.defs.sim_entsoe import representative_specs
from atlas_pipelines.sources.gridstatus.prices import contracts, day_bounds
from atlas_pipelines.worker import AtlasClient, urllib_send


def check_intervals(df, contract, day, specs=None):
    start, end = day_bounds(day, contract['timezone'])
    hours = int((end-start).total_seconds()/3600)
    expected = [start + timedelta(hours=i) for i in range(hours)]
    frames = [df] if specs is None else [df.filter(pl.col('spec_id') == spec) for spec in sorted(specs)]
    for frame in frames:
        if frame.sort('interval_start_utc')['interval_start_utc'].to_list() != expected:
            raise ValueError('duplicate, missing or off-day interval')
        if set(frame['interval_minutes']) != {60}:
            raise ValueError('unexpected interval duration')
        if 'interval_end_utc' in frame.columns:
            if frame.sort('interval_start_utc')['interval_end_utc'].to_list() != [x+timedelta(hours=1) for x in expected]:
                raise ValueError('wrong interval end')


def check_lineage(df, price_hash):
    if not price_hash or set(df['input_snapshot_ids']) != {price_hash}:
        raise ValueError('simulation lineage differs from current price input')


def audit(start, end, lake, client):
    errors, counts = [], {}
    specs = {s.spec_id for s in representative_specs()}
    for market, c in contracts().items():
        slug = market + '_' + c['zone'].lower()
        price_hashes = {}
        for kind in ('power_prices', 'sim_daily', 'sim_dispatch'):
            asset = ('silver.' if kind == 'power_prices' else 'gold.') + kind + '__' + slug
            status, parts = client.call('GET', f'/assets/{asset}/partitions?limit=20000')
            if status != 200:
                errors.append({'asset': asset, 'error': f'catalog HTTP {status}'})
                continue
            pointers = {p['partition_key']: p['current'] for p in parts or [] if p.get('current')}
            total = 0
            day = start
            while day <= end:
                try:
                    p = pointers.get(day.isoformat())
                    if p is None:
                        raise ValueError('missing current partition')
                    path = absolute_path(str(lake), p['uri'])
                    if sha256_file(path) != p['content_hash']:
                        raise ValueError('file hash differs from current pointer')
                    df = pl.read_parquet(path)
                    a, b = day_bounds(day, c['timezone'])
                    hours = int((b-a).total_seconds()/3600)
                    expected = hours if kind == 'power_prices' else len(specs) * (1 if kind == 'sim_daily' else hours)
                    if df.height != expected or df['local_date'].unique().to_list() != [day]:
                        raise ValueError('wrong row count or local date')
                    if set(df['zone']) != {c['zone']} or set(df['market']) != {c['canonical_market']}:
                        raise ValueError('wrong market or hub')
                    if kind != 'sim_dispatch' and set(df['currency']) != {'USD'}:
                        raise ValueError('wrong currency')
                    if kind != 'power_prices' and (set(df['spec_id']) != specs or set(df['foresight']) != {'perfect'}):
                        raise ValueError('wrong specs or foresight')
                    if kind == 'sim_daily' and set(df['solver_status']) != {'optimal'}:
                        raise ValueError('nonoptimal simulation')
                    if kind == 'power_prices':
                        check_intervals(df, c, day)
                        price_hashes[day] = p['content_hash']
                    elif kind == 'sim_dispatch':
                        check_intervals(df, c, day, specs)
                    else:
                        check_lineage(df, price_hashes.get(day))
                    total += df.height
                except (ValueError, OSError, KeyError, pl.exceptions.PolarsError) as error:
                    errors.append({'asset': asset, 'day': day.isoformat(), 'error': str(error)})
                day += timedelta(days=1)
            counts[asset] = total
    return {'from': str(start), 'to': str(end), 'rows': counts, 'errors': errors,
            'independent_iso_reconciliation': 'pending', 'foresight': 'perfect', 'currency': 'USD'}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--from', dest='start', required=True, type=date.fromisoformat)
    parser.add_argument('--to', dest='end', required=True, type=date.fromisoformat)
    args = parser.parse_args()
    if args.end < args.start:
        parser.error('end precedes start')
    root = Path(__file__).resolve().parents[1]
    client = AtlasClient(urllib_send(os.environ.get('ATLAS_URL', 'http://127.0.0.1:8080')))
    result = audit(args.start, args.end, root/'lake', client)
    folder = root/'local_only/gridstatus'/datetime.now(timezone.utc).strftime('audit-%Y%m%dT%H%M%SZ')
    folder.mkdir(exist_ok=False)
    (folder/'coverage.json').write_text(json.dumps(result, indent=2), encoding='utf-8')
    print(json.dumps({'report': str(folder/'coverage.json'), 'rows': result['rows'], 'errors': len(result['errors'])}))
    raise SystemExit(1 if result['errors'] else 0)


if __name__ == '__main__':
    main()
