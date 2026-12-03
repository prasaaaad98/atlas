"""Fetch observed weekly hydro reservoir filling (ENTSO-E 16.1.D) for the LT model zones.

Why: the full-year rolling-horizon run needs observed reservoir levels to start each window and
to set its end target (docs/architecture/lt-e2-hydro-reservoirs.md). Run with the pipelines venv
from the repo root.

  fetch  OWNER-RUN, network, ENTSOE_TOKEN (env or .env; never printed): one request per area and
         calendar year (config/lt/hydro_reservoirs.yaml: 19 zones + 2 country cross-checks, 11 years
         = 231 requests, about 4 minutes at the entsoe limit of 60/min). Saves every response
         unchanged with a .meta.json (redacted URL, status, outcome class, SHA-256) into a new
         local_only/lt/raw/entsoe-hydro-reservoirs-<utc stamp>/ directory; never overwrites.
         --dry-run lists the requests without network.

Data stays local (ENTSO-E data is not redistributed; local_only is gitignored).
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
from atlas_pipelines.lt import hydro_reservoirs as h  # noqa: E402

RAW_ROOT = REPO / "local_only/lt/raw"


def load_config() -> dict:
    cfg = yaml.safe_load((REPO / "config/lt/hydro_reservoirs.yaml").read_text())
    if cfg.get("version") != 1:
        raise ValueError("config/lt/hydro_reservoirs.yaml: unsupported version")
    return cfg


def requests(cfg: dict) -> list[tuple[str, str, int]]:
    """(label, eic, year): model zones first, then the country cross-checks."""
    areas = [(z, v["eic"]) for z, v in cfg["zones"].items()] + [(c, v["eic"]) for c, v in cfg["cross_check"].items()]
    return [(label, eic, y) for label, eic in areas for y in cfg["years"]]


def fetch(args) -> int:
    from atlas_pipelines.cli import _load_dotenv
    from atlas_pipelines.core.hashing import sha256_bytes
    from atlas_pipelines.core.http import RateLimiter, http_get
    from atlas_pipelines.core.limits import load_limit
    from atlas_pipelines.core.markets import iso_utc
    from atlas_pipelines.sources.entsoe import day_ahead as da

    cfg = load_config()
    reqs = requests(cfg)
    print(f"{len(reqs)} requests")
    if args.dry_run:
        for label, eic, y in reqs:
            print(f"  {label} {y}  {h.request_params(eic, y)}")
        return 0
    _load_dotenv(REPO / ".env", ("ENTSOE_TOKEN",))
    token = os.environ.get("ENTSOE_TOKEN")
    if not token:
        print("ENTSOE_TOKEN is not set (environment or .env)")
        return 2
    out = RAW_ROOT / f"entsoe-hydro-reservoirs-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
    out.mkdir(parents=True, exist_ok=False)
    limiter = RateLimiter(load_limit("entsoe", REPO / "config" / "limits").rpm)
    failures = 0
    for label, eic, y in reqs:
        res = http_get(da.BASE_URL, {**h.request_params(eic, y), "securityToken": token},
                       limiter=limiter, secret_params=("securityToken",))
        print(f"{label} {y}: {res.status} {res.outcome} {res.error_class or ''}")
        stem = f"{label}_{y}_A72_A16"
        meta = {"source": "entsoe", "label": label, "eic": eic, "year": y,
                "item": "16.1.D Aggregated Filling Rate of Water Reservoirs and Hydro Storage Plants (A72/A16)",
                "url": res.url_redacted, "http_status": res.status, "outcome": res.outcome,
                "error_class": res.error_class, "detail": res.detail,
                "fetched_at": iso_utc(datetime.now(timezone.utc)), "code_version": h.CODE_VERSION}
        if res.outcome != "unknown":
            (out / f"{stem}.xml").write_bytes(res.body)
            meta.update(sha256=sha256_bytes(res.body), bytes=len(res.body))
        (out / f"{stem}.meta.json").write_text(json.dumps(meta, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        failures += res.outcome != "succeeded"
    # A zone with no published data answers with an acknowledgement document (saved, failed_definite);
    # the build lists it rather than treating it as an error here.
    print(f"saved to {out}  (failed or unknown: {failures}); send the output to Claude for the build step")
    return 0


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    f = sub.add_parser("fetch")
    f.add_argument("--dry-run", action="store_true", help="list the requests without network")
    args = p.parse_args()
    return {"fetch": fetch}[args.cmd](args)


if __name__ == "__main__":
    sys.exit(main())
