"""Offline step-3 acceptance audit against current Atlas pointers.

Run after analytics_gridstatus_monthly. Verifies all configured months, report
hashes, native currency, day coverage and index sums against daily simulations.
Only the local control plane is contacted; no Grid Status quota is consumed.
"""
import calendar
import json
import math
import os
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import polars as pl

from atlas_pipelines.cli import atlas_pointers
from atlas_pipelines.core.hashing import sha256_file
from atlas_pipelines.core.lake import absolute_path
from atlas_pipelines.defs.gridstatus_prices import month_end
from atlas_pipelines.defs.sim_entsoe import representative_specs
from atlas_pipelines.sources.gridstatus.prices import contracts
from atlas_pipelines.worker import AtlasClient, urllib_send


def audit(lake, client):
    configs = contracts()
    prefixes = tuple(layer + kind + '__' + name + '_' + c['zone'].lower()
                     for name, c in configs.items()
                     for layer, kind in [('gold.', 'spread_index'), ('gold.', 'battery_index_monthly'),
                                         ('gold.', 'report_battery'), ('gold.', 'sim_daily'), ('silver.', 'power_prices')])
    pointers = {(p['asset_key'], p['partition_key']): p for p in atlas_pointers(client, prefixes)}
    errors, counts = [], {}

    def read(asset, day, parquet=True):
        pointer = pointers.get((asset, str(day)))
        if pointer is None:
            raise ValueError(f'missing current pointer: {asset} {day}')
        path = absolute_path(lake, pointer['uri'])
        if sha256_file(path) != pointer['content_hash']:
            raise ValueError(f'hash differs: {asset} {day}')
        return pl.read_parquet(path) if parquet else path.read_text(encoding='utf-8')

    specs = {s.spec_id: s.power_mw for s in representative_specs()}
    for name, c in configs.items():
        slug = name + '_' + c['zone'].lower()
        month, cutoff = date.fromisoformat(c['history_start']), date.fromisoformat(c['history_end'])
        counts[name] = dict(months=0, spread_rows=0, index_rows=0, reports=0, complete_months=0)
        while month <= cutoff:
            try:
                end = min(month_end(month), cutoff + timedelta(days=1))
                days = [month + timedelta(days=i) for i in range((end-month).days)]
                spreads = read('gold.spread_index__' + slug, month)
                index = read('gold.battery_index_monthly__' + slug, month)
                report = read('gold.report_battery__' + slug, month, False)
                for frame in (spreads, index):
                    for col, value in [('zone', c['zone']), ('market', c['canonical_market']), ('currency', c['currency'])]:
                        if set(frame[col]) != {value}:
                            raise ValueError(f'wrong {col}')
                expected = {(d, p) for d in days for p in ('tb1', 'tb2', 'tb4')}
                if set(spreads.select('local_date', 'product').iter_rows()) != expected or spreads.height != len(expected):
                    raise ValueError('spread coverage or duplicates')
                if index.height != len(specs) or set(index['spec_id']) != set(specs) or set(index['month']) != {month}:
                    raise ValueError('index coverage or duplicates')
                daily = pl.concat([read('gold.sim_daily__' + slug, d) for d in days])
                for d in days:
                    for asset in ('gold.sim_daily__' + slug, 'silver.power_prices__' + slug):
                        pointer = pointers.get((asset, str(d)))
                        if not pointer or f'{asset} {d} {pointer["content_hash"]}' not in report:
                            raise ValueError('report lineage differs from current inputs')
                    price_hash = pointers[('silver.power_prices__' + slug, str(d))]['content_hash']
                    if set(daily.filter(pl.col('local_date') == d)['input_snapshot_ids']) != {price_hash}:
                        raise ValueError('simulation lineage differs from current prices')
                n = calendar.monthrange(month.year, month.month)[1]
                complete = len(days) == n
                for row in index.iter_rows(named=True):
                    source = daily.filter(pl.col('spec_id') == row['spec_id'])
                    revenue = float(source['revenue'].sum()) / specs[row['spec_id']]
                    if source.height != len(days) or set(source['local_date']) != set(days):
                        raise ValueError('daily simulation coverage differs')
                    if not math.isclose(row['revenue_per_mw'], revenue, rel_tol=1e-10, abs_tol=1e-6):
                        raise ValueError('index sum differs from simulation')
                    if (row['days_included'], row['days_in_month'], row['complete'], row['band'], row['foresight']) != (
                            len(days), n, complete, 'upper', 'perfect'):
                        raise ValueError('wrong completeness or benchmark label')
                    if complete:
                        if not math.isclose(row['annualised_per_mw'], revenue/n*365, rel_tol=1e-10, abs_tol=1e-6):
                            raise ValueError('annualised sum differs')
                    elif row['annualised_per_mw'] is not None:
                        raise ValueError('partial month annualised')
                if c['currency']+'/MWh' not in report or 'perfect foresight' not in report:
                    raise ValueError('report currency or methodology missing')
                counts[name]['months'] += 1
                counts[name]['spread_rows'] += spreads.height
                counts[name]['index_rows'] += index.height
                counts[name]['reports'] += 1
                counts[name]['complete_months'] += int(complete)
            except (ValueError, OSError) as error:
                errors.append(dict(market=name, month=str(month), error=str(error)))
            month = month_end(month)
    return dict(counts=counts, errors=errors)


if __name__ == '__main__':
    result = audit(os.environ.get('LAKE_ROOT', 'lake'),
                   AtlasClient(urllib_send(os.environ.get('ATLAS_URL', 'http://127.0.0.1:8080'))))
    stamp = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    path = Path('local_only/gridstatus') / f'analytics-audit-{stamp}.json'
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(result, indent=2)+'\n', encoding='utf-8')
    print(json.dumps(dict(receipt=str(path), **result), indent=2))
    raise SystemExit(bool(result['errors']))
