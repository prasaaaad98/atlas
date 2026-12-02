"""OWNER-APPROVED one-request probe (2026-12-02): can one Grid Status query return several hubs?

Why: the free plan allows 250 requests/month; extra ERCOT hubs only fit if one request can
carry several locations (rows are plentiful). Uses the shared Atlas request budget (reserve
before HTTP), saves the raw response unchanged with its hash, and checks per-hub completeness
with the same rules as the production parser. Prints counts only; never the API key.
Run: pipelines/.venv/Scripts/python.exe scripts/gridstatus_multihub_probe.py  (Atlas must be up)
"""
import json
import sys
from collections import Counter
from datetime import date, datetime, timezone
from hashlib import sha256
from pathlib import Path

from atlas_pipelines.cli import _load_dotenv
from atlas_pipelines.sources.gridstatus import client
from atlas_pipelines.sources.gridstatus.prices import contracts, day_bounds

ROOT = Path(__file__).resolve().parents[1]
HUBS = ['HB_NORTH', 'HB_WEST', 'HB_HOUSTON', 'HB_SOUTH']   # ERCOT trading hubs
DAY = date(2026, 11, 30)                                    # completed local delivery day

_load_dotenv(ROOT / '.env', ('GRID_STATUS', 'GRIDSTATUS_API_KEY'))
c = contracts()['ercot']
a, b = day_bounds(DAY, c['timezone'])
hours = int((b - a).total_seconds() // 3600)
bound = hours * len(HUBS) + 1                 # expected rows + 1 detects truncation
result = client.fetch(c['dataset'], dict(start_time=a.isoformat(), end_time=b.isoformat(),
                      filter_column='location', filter_value=','.join(HUBS), filter_operator='in',
                      limit=bound, page_size=bound, return_format='json'), bound)
out = ROOT / 'local_only/gridstatus' / datetime.now(timezone.utc).strftime('multihub-probe-%Y%m%dT%H%M%SZ')
out.mkdir(parents=True, exist_ok=False)
(out / 'response.json').write_bytes(result.body or b'')
report = dict(day=str(DAY), hubs=HUBS, http_status=result.status, outcome=result.outcome,
              url_redacted=result.url_redacted, bytes=len(result.body or b''),
              sha256=sha256(result.body or b'').hexdigest(), expected_rows_per_hub=hours)
if result.status == 200:
    obj = json.loads(result.body)
    rows = obj.get('data') or []
    per_hub = Counter(r.get('location') for r in rows)
    starts = {h: sorted({r['interval_start_utc'] for r in rows if r.get('location') == h}) for h in HUBS}
    report.update(has_next_page=obj.get('meta', {}).get('hasNextPage'), rows=len(rows),
                  rows_per_hub=dict(per_hub), unexpected_locations=sorted(set(per_hub) - set(HUBS)),
                  markets=sorted({r.get('market') for r in rows}),
                  location_types=sorted({r.get('location_type') for r in rows}),
                  complete_per_hub={h: len(starts[h]) == hours and per_hub[h] == hours for h in HUBS},
                  finite_prices=all(isinstance(r.get(c['price_column']), (int, float)) for r in rows))
(out / 'report.json').write_text(json.dumps(report, indent=1))
print(json.dumps({k: v for k, v in report.items() if k != 'url_redacted'}, indent=1))
print('saved', out.relative_to(ROOT))
sys.exit(0 if result.status == 200 else 1)
