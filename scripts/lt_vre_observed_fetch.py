"""OWNER-RUN: fetch observed wind and solar output of Germany's AC neighbours from ENTSO-E (E3 input check).

Why: the hindcast's renewable output is wrong by zone and technology (ADR-E11); the neighbours' supply
sets German import prices, so their wind and solar must be checked against what was observed too.
The lake already holds DE_LU, ES and SE3; this fetches the zones marked `observed: fetch` in
config/lt/vre_check.yaml for the fit and check years.

  --dry-run  offline: lists every request (zone, year, window, production type, UTC period).
  (default)  network, ENTSOE_TOKEN (env or .env; never printed): requests ENTSO-E 16.1.B&C Actual
             Generation per Production Type (A75/A16), one zone and type per request, through the
             entsoe limit key (config/limits/entsoe.yaml). Saves every response unchanged with a
             .meta.json (redacted URL, status, outcome class, SHA-256) into a new
             local_only/lt/raw/entsoe-vre-<utc stamp>/ directory; never overwrites.

Run with the pipelines venv from the repo root. Data stays local (ENTSO-E data is not redistributed;
local_only is gitignored). Atlas records each attempt's outcome; it does not control what ENTSO-E
published (a type a zone does not have comes back as an acknowledgement, recorded as such).
"""
import argparse
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

import yaml

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "pipelines"))
from atlas_pipelines.lt import vre_check as v  # noqa: E402

RAW_ROOT = REPO / "local_only/lt/raw"


def requests() -> list[dict]:
    from atlas_pipelines.core.markets import load_registry

    cfg = yaml.safe_load((REPO / "config/lt/vre_check.yaml").read_text())
    if cfg.get("version") != 1:
        raise ValueError("config/lt/vre_check.yaml: unsupported version")
    nz = load_registry(REPO / "config" / "markets")["entsoe"].raw["entsoe"]["neighbour_zones"]
    return v.fetch_requests(cfg, nz)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--dry-run", action="store_true", help="list the requests, no network")
    args = ap.parse_args(argv)
    reqs = requests()
    print(f"{len(reqs)} requests (ENTSO-E A75/A16, one zone and production type each)")
    if args.dry_run:
        for r in reqs:
            p = v.request_params(r["eic"], r["psr"], r["start"], r["end"])
            print(f"  {r['zone']:4} {r['year']} w{r['window']} {r['tech']:8} {p['psrType']} "
                  f"{p['periodStart']}..{p['periodEnd']}  in_Domain={p['in_Domain']}")
        return 0

    from atlas_pipelines.cli import _load_dotenv
    from atlas_pipelines.core.hashing import sha256_bytes
    from atlas_pipelines.core.http import RateLimiter, http_get
    from atlas_pipelines.core.limits import load_limit
    from atlas_pipelines.core.markets import iso_utc
    from atlas_pipelines.sources.entsoe import day_ahead as da

    _load_dotenv(REPO / ".env", ("ENTSOE_TOKEN",))
    token = os.environ.get("ENTSOE_TOKEN")
    if not token:
        print("ENTSOE_TOKEN is not set (environment or .env)")
        return 2
    out = RAW_ROOT / f"entsoe-vre-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
    out.mkdir(parents=True, exist_ok=False)
    limiter = RateLimiter(load_limit("entsoe", REPO / "config" / "limits").rpm)
    failures = 0
    for r in reqs:
        params = v.request_params(r["eic"], r["psr"], r["start"], r["end"])
        res = http_get(da.BASE_URL, {**params, "securityToken": token}, limiter=limiter,
                       secret_params=("securityToken",), timeout=180.0)
        print(f"{r['stem']}: {res.status} {res.outcome} {res.error_class or ''}")
        meta = {"source": "entsoe", "item": "16.1.B&C Actual Generation per Production Type (A75/A16)",
                "zone": r["zone"], "eic": r["eic"], "year": r["year"], "window": r["window"],
                "tech": r["tech"], "psr": r["psr"], "period_start_utc": iso_utc(r["start"]),
                "period_end_utc": iso_utc(r["end"]), "url": res.url_redacted, "http_status": res.status,
                "outcome": res.outcome, "error_class": res.error_class, "detail": res.detail,
                "fetched_at": iso_utc(datetime.now(timezone.utc)), "code_version": v.CODE_VERSION}
        if res.outcome != "unknown":
            (out / f"{r['stem']}.xml").write_bytes(res.body)
            meta.update(sha256=sha256_bytes(res.body), bytes=len(res.body))
        (out / f"{r['stem']}.meta.json").write_text(json.dumps(meta, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        failures += res.outcome != "succeeded"
    print(f"saved to {out}  (failed or unknown: {failures})")
    return 0 if failures == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
