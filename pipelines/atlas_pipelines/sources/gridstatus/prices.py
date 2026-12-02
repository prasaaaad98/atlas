"""Pure hosted DA price parser used by ingestion and offline fixture tests.

Rejects incomplete or misidentified days; never fills gaps or guesses timestamps.
Market identity and provider fields come from the versioned source contract.
"""
from __future__ import annotations

import hashlib
import json
import math
from datetime import date, datetime, time, timedelta, timezone
from zoneinfo import ZoneInfo

import polars as pl
import yaml

from atlas_pipelines.core.config import REPO_ROOT
from atlas_pipelines.core.schemas import POWER_PRICES


def contracts() -> dict:
    result = {}
    for name in ('ercot', 'pjm'):
        raw = yaml.safe_load((REPO_ROOT / f'config/markets/{name}.yaml').read_text(encoding='utf-8'))
        result[name] = {**raw['gridstatus'], 'zone': raw['zones'][0], 'timezone': raw['timezone'],
                        'currency': raw['currency'], 'canonical_market': raw['products']['DAM']['canonical_market']}
    return result


def price_values_hash(df: pl.DataFrame) -> str:
    """Content identity of a day's prices (interval start + exact float), independent of
    which raw response carried them. Lets a re-fetch with unchanged values keep the
    first receipt time, while any revised value counts from its own receipt."""
    lines = sorted(f'{t.isoformat()}|{float(p)!r}' for t, p in zip(df['interval_start_utc'], df['price']))
    return 'sha256:' + hashlib.sha256('\n'.join(lines).encode()).hexdigest()


def day_bounds(day: date, tz: str) -> tuple[datetime, datetime]:
    zone = ZoneInfo(tz)
    return tuple(datetime.combine(d, time(), zone).astimezone(timezone.utc)
                 for d in (day, day + timedelta(days=1)))


def timestamp(value: str) -> datetime:
    dt = datetime.fromisoformat(value)
    if dt.tzinfo is None or dt.utcoffset() != timedelta(0):
        raise ValueError('provider UTC timestamp missing UTC offset')
    return dt.astimezone(timezone.utc)


def parse_day(raw: bytes, contract: dict, day: date, source_uri: str) -> pl.DataFrame:
    obj = json.loads(raw)
    if obj.get('meta', {}).get('hasNextPage') is not False:
        raise ValueError('response completeness not established')
    rows = obj.get('data')
    if not isinstance(rows, list) or not rows:
        raise ValueError('no price rows')
    start, end = day_bounds(day, contract['timezone'])
    expected = int((end - start).total_seconds() // 3600)
    if len(rows) != expected:
        raise ValueError('incomplete daily interval count')
    parsed = []
    for r in rows:
        if (r.get('location') != contract['location'] or
                r.get('location_type') != contract['location_type'] or
                r.get('market') != 'DAY_AHEAD_HOURLY' or
                ('location_id' in contract and r.get('location_id') != contract['location_id'])):
            raise ValueError('wrong market or location identity')
        a, b = timestamp(r['interval_start_utc']), timestamp(r['interval_end_utc'])
        value = r.get(contract['price_column'])
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
            raise ValueError('price must be finite numeric')
        if b - a != timedelta(hours=1):
            raise ValueError('expected hourly interval')
        parsed.append((a, b, float(value)))
    parsed.sort()
    if [r[0] for r in parsed] != [start + timedelta(hours=i) for i in range(expected)]:
        raise ValueError('duplicate, missing or off-day interval')
    records = [dict(market=contract['canonical_market'], zone=contract['zone'],
                    interval_start_utc=a, interval_end_utc=b, interval_minutes=60,
                    local_date=day, local_block=i + 1, price=p, currency=contract['currency'],
                    source_uri=source_uri) for i, (a, b, p) in enumerate(parsed)]
    return pl.DataFrame(records, schema={k: dtype for k, (dtype, _) in POWER_PRICES.items()})
