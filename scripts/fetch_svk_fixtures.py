"""Download official SVK JSON responses verbatim; run from repo root.
No third-party dependencies (Windows may need: pip install tzdata).
Mimer FCR output stays local pending a licence check.
"""
import argparse
import hashlib
import json
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

BASE = 'https://data.svk.se/api/action/datastore_search'
MIMER = 'https://mimer.svk.se/api/MimerAPI/GetPrimaryRegulationStatisticsPerbiddingArea'
SOURCES = {
    'afrr': ('6351d2cc-1657-43eb-b112-b8408c700529', 'afrr_capacity_market'),
    'mfrr': ('0c56e30d-8fce-4c27-afc8-621c230ae34d', 'mfrr_capacity_market'),
    'fcr_archive': ('72ef5ec0-d0d7-4d22-95e9-4f22b3048af4', 'fcr_capacity_market'),
}
DATES = (date(2026, 11, 18), date(2026, 3, 29), date(2025, 10, 26))

def bounds(day):
    zone = ZoneInfo('Europe/Stockholm')
    return tuple(datetime.combine(d, datetime.min.time(), zone).astimezone(timezone.utc)
                 for d in (day, day + timedelta(days=1)))

def fetch(url, dest, meta, ckan):
    if dest.exists() or dest.with_suffix('.metadata.json').exists():
        raise FileExistsError(f'Refusing to overwrite {dest}')
    with urlopen(Request(url, headers={'Accept': 'application/json', 'Accept-Encoding': 'identity', 'User-Agent': 'SVK research fixture downloader/1.0'}), timeout=90) as r:
        raw = r.read()
        final_url = r.geturl()
        content_type = r.headers.get('Content-Type')
    payload = json.loads(raw)
    if ckan:
        if payload.get('success') is not True:
            raise ValueError('CKAN returned an error')
        result = payload['result']
        rows = result['records']
        total = result.get('total')
        if not isinstance(total, int) or len(rows) != total:
            raise ValueError(f'Cannot establish complete response: {len(rows)} / {total}')
    else:
        if not isinstance(payload, list):
            raise ValueError('Unexpected Mimer response type')
        rows = payload
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_bytes(raw)
    meta.update(downloaded_at_utc=datetime.now(timezone.utc).isoformat(), request_url=url,
                response_url=final_url, content_type=content_type, sha256=hashlib.sha256(raw).hexdigest(),
                bytes=len(raw), response_rows=len(rows), filename=dest.name,
                coverage_verified=False)
    if ckan:
        meta['observed_bidding_zones'] = sorted({str(row.get('bidding_zone')) for row in rows})
        meta['observed_price_units'] = sorted({str(row.get('price_unit')) for row in rows})
        meta['se3_rows_if_literal_SE3'] = sum(str(row.get('bidding_zone')).upper() == 'SE3' for row in rows)
    dest.with_suffix('.metadata.json').write_text(json.dumps(meta, indent=2)+'\n', encoding='utf-8')
    print(f'{dest}: {len(rows)} rows; coverage not yet verified')
    if not rows:
        raise ValueError('Empty response saved for diagnosis, not a valid price fixture')

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--out', type=Path, default=Path('pipelines/tests/fixtures/svk'))
    parser.add_argument('--day', type=date.fromisoformat, action='append')
    args = parser.parse_args()
    failures = []
    for day in args.day or DATES:
        lo, hi = bounds(day)
        common = dict(delivery_date_sweden=str(day), start_utc=lo.isoformat(), end_utc_exclusive=hi.isoformat(),
                      expected_delivery_hours=int((hi-lo).total_seconds()/3600), page_stated_price_unit='EUR/MW',
                      temporal_resolution='PT60M', publisher='Svenska kraftnät')
        for name, (rid, slug) in SOURCES.items():
            if name == 'fcr_archive' and day >= date(2026, 6, 12):
                continue
            filters = {'start_time_utc': {'gte': lo.strftime('%Y-%m-%dT%H:%M:%S'), 'lt': hi.strftime('%Y-%m-%dT%H:%M:%S')}}
            url = BASE + '?' + urlencode({'resource_id':rid, 'filters':json.dumps(filters,separators=(',',':')), 'sort':'start_time_utc asc, _id asc', 'limit':2000})
            meta = dict(common, source_page=f'https://data.svk.se/dataset/{slug}/resource/{rid}', licence='CC-BY-4.0',
                        licence_url='https://creativecommons.org/licenses/by/4.0/', attribution='Produced by Svk business units',
                        selection='All areas and reserve directions, filtered by UTC delivery day; original JSON response')
            try:
                fetch(url, args.out / f'{name}_{day}.json', meta, True)
            except Exception as exc:
                failures.append((name,str(day),str(exc)))
        # Query a padded local date range because Mimer boundary semantics are not verified.
        # Keep all products/rounds; compare only target delivery day after parsing separately.
        url = MIMER + '?' + urlencode({'periodFrom':str(day-timedelta(days=1)), 'periodTo':str(day+timedelta(days=1))})
        meta = dict(common, source_page='https://mimer.svk.se/Primaryregulation/PrimaryRegulationIndex',
                    api_docs='https://mimer.svk.se/swagger/ui/index', licence='UNCONFIRMED - KEEP LOCAL',
                    selection='Padded date range; all products and auction rounds requested; validate actual response')
        try:
            fetch(url, args.out / 'local_only' / f'fcr_mimer_{day}.json', meta, False)
        except Exception as exc:
            failures.append(('fcr_mimer',str(day),str(exc)))
    for item in failures:
        print('FAILED:', *item)
    return int(bool(failures))

if __name__ == '__main__':
    raise SystemExit(main())
