"""Save real ECB euro reference rates (USD per EUR) as test fixtures, verbatim (C5). Run from repo root.

Source: ECB Data Portal API, series EXR.D.USD.EUR.SP00.A ("ECB reference exchange rate, US
dollar/Euro, 2.15 pm (C.E.T.)"). Owner approved the source 2026-11-27; reuse requires citing the
ECB as source (docs/data/sources/ecb.md). Refuses to overwrite a saved file. Stdlib only.
Usage: python scripts/fetch_ecb_fixtures.py [YYYY-MM ...]   (default 2026-10 2025-12)
"""

import calendar
import hashlib
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import Request, urlopen

BASE = "https://data-api.ecb.europa.eu/service/data/EXR/D.USD.EUR.SP00.A"
OUT = Path("pipelines/tests/fixtures/ecb")

for month in sys.argv[1:] or ["2026-10", "2025-12"]:
    y, m = (int(x) for x in month.split("-"))
    url = BASE + "?" + urlencode({"startPeriod": f"{month}-01", "endPeriod": f"{month}-{calendar.monthrange(y, m)[1]:02d}",
                                  "format": "csvdata"})
    dest = OUT / f"usd_eur_{month}.csv"
    if dest.exists():
        print(f"refusing to overwrite {dest}")
        continue
    with urlopen(Request(url, headers={"User-Agent": "atlas-research-client/1.0", "Accept": "text/csv"}), timeout=60) as r:
        raw, status, ctype = r.read(), r.status, r.headers.get("Content-Type")
    OUT.mkdir(parents=True, exist_ok=True)
    dest.write_bytes(raw)
    meta = {"source": "ECB Data Portal", "series": "EXR.D.USD.EUR.SP00.A", "month": month, "url": url, "http_status": status,
            "content_type": ctype, "fetched_at": datetime.now(timezone.utc).isoformat(), "bytes": len(raw),
            "sha256": "sha256:" + hashlib.sha256(raw).hexdigest()}
    dest.with_suffix(".meta.json").write_text(json.dumps(meta, indent=2) + "\n", encoding="utf-8")
    print(f"saved {dest} ({len(raw)} bytes, {raw.count(b'EXR.D.USD')} rows)")
