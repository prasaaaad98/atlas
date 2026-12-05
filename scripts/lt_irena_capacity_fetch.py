"""Renewable capacity statistics (IRENASTAT) for the hindcasts, saved with a receipt (ADR-E11).

Why: PyPSA-Eur's default takes renewable capacities only from powerplantmatching's plant list, which
misses most distributed solar and small wind outside Germany (2023 check: SE3 observed peak 118% of
model onshore capacity, NL/BE/AT/CH model solar 6.3/0.8/0.6/0.1 GW). With
estimate_renewable_capacities.from_irenastat the model tops each country up to the IRENA national
total of the hindcast year. powerplantmatching would otherwise download the file itself, unversioned
and without a receipt, during a solve.

  fetch    OWNER-RUN, network, no key: downloads the file powerplantmatching 0.9.1 is configured
           for (its config.yaml `IRENA` entry) into a new local_only/lt/raw/irenastat-<utc stamp>/
           with a .meta.json (URL, status, outcome class, SHA-256, bytes).
  install  offline: verifies the newest (or --raw-dir) download against its receipt, checks that it
           is the expected table (columns, years present), and copies it into powerplantmatching's
           data directory (--pm-data-dir; printed by the LT environment) so solves read it offline.
           Refuses to overwrite a different existing file.

Run with the pipelines venv from the repo root. Data stays local (local_only is gitignored).
"""
import argparse
import csv
import io
import json
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "pipelines"))

RAW_ROOT = REPO / "local_only/lt/raw"
FILE = "IRENASTAT_capacities_2000-2025.csv"
# powerplantmatching 0.9.1 package_data/config.yaml, IRENA.url (read 2026-12-05 in the LT environment).
URL = "https://tubcloud.tu-berlin.de/s/qALFkR8eB73FWA9/download/IRENASTAT_capacities_2000-2025.csv"
CODE_VERSION = "lt-irena-fetch-1"
NEEDED_COLUMNS = {"Country/area", "Technology", "Year", "Electricity capacity statistics"}


def fetch(_args) -> int:
    from atlas_pipelines.core.hashing import sha256_bytes
    from atlas_pipelines.core.http import RateLimiter, http_get
    from atlas_pipelines.core.markets import iso_utc

    out = RAW_ROOT / f"irenastat-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
    out.mkdir(parents=True, exist_ok=False)
    res = http_get(URL, {}, limiter=RateLimiter(6), timeout=180.0)
    meta = {"source": "IRENASTAT via powerplantmatching 0.9.1 config", "url": res.url_redacted,
            "http_status": res.status, "outcome": res.outcome, "error_class": res.error_class,
            "detail": res.detail, "fetched_at": iso_utc(datetime.now(timezone.utc)), "code_version": CODE_VERSION}
    if res.outcome != "unknown":
        (out / FILE).write_bytes(res.body)
        meta.update(sha256=sha256_bytes(res.body), bytes=len(res.body))
    (out / f"{FILE}.meta.json").write_text(json.dumps(meta, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(f"{res.status} {res.outcome} {res.error_class or ''} -> {out}")
    return 0 if res.outcome == "succeeded" else 1


def install(args) -> int:
    from atlas_pipelines.core.hashing import sha256_bytes

    raw = args.raw_dir or max((p for p in RAW_ROOT.glob("irenastat-*") if p.is_dir()), key=lambda p: p.name, default=None)
    if raw is None:
        print("no irenastat-* directory; run fetch first")
        return 2
    meta = json.loads((raw / f"{FILE}.meta.json").read_text())
    data = (raw / FILE).read_bytes()
    if meta.get("outcome") != "succeeded" or meta.get("sha256") != sha256_bytes(data):
        print(f"{raw.name}: receipt mismatch or not succeeded; not installed")
        return 1
    lines = [ln for ln in data.decode("utf-8-sig").splitlines() if not ln.startswith("#")]
    header = set(next(csv.reader([lines[0]])))
    if not NEEDED_COLUMNS <= header:
        print(f"unexpected columns {sorted(header)}; not installed")
        return 1
    rows = list(csv.DictReader(io.StringIO("\n".join(lines))))
    years = sorted({r["Year"] for r in rows})
    print(f"{len(rows)} rows, years {years[0]}..{years[-1]}")
    for y in ("2023", "2024", "2025"):
        print(f"  {y}: {'present' if y in years else 'MISSING'}")
    target = args.pm_data_dir / FILE
    if target.exists():
        if sha256_bytes(target.read_bytes()) == meta["sha256"]:
            print(f"already installed: {target}")
            return 0
        print(f"{target} exists with different content; not overwritten")
        return 1
    args.pm_data_dir.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(raw / FILE, target)
    print(f"installed {target} (sha256 {meta['sha256']})")
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("fetch")
    i = sub.add_parser("install")
    i.add_argument("--pm-data-dir", type=Path, required=True)
    i.add_argument("--raw-dir", type=Path)
    args = ap.parse_args(argv)
    return {"fetch": fetch, "install": install}[args.cmd](args)


if __name__ == "__main__":
    sys.exit(main())
