"""Offline: write the renewable capacity targets and factors a hindcast solve reads (PyPSA-Eur patch 0009).

Why (ADR-E11): the solve scales each country's wind and solar capacity to its IRENASTAT total of the
hindcast year and multiplies each bus by an energy factor k fitted on 2023 observed output only
(scripts/lt_vre_check.py --fit-out). This script turns those into the two CSVs patch 0009 reads.
Run with the pipelines venv from the repo root:

  python scripts/lt_renewable_capacity_files.py --year 2024 --fit FIT.json --model-meta vre_model.json

  --fit         factors file from lt_vre_check.py --fit-out (must be a fit year's)
  --model-meta  vre_model.json of an export of the same model (bus list per country)

Writes local_only/lt/renewable-capacity/y<year>-<utc stamp>/{targets.csv, factors.csv, manifest.json};
never overwrites. The manifest records the IRENA file and SHA-256, the fit file and SHA-256, and the
source of every bus factor. Point config atlas.renewable_capacity.{targets,factors} at the CSVs.
"""
import argparse
import csv
import hashlib
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import yaml

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "pipelines"))
from atlas_pipelines.lt import vre_check as v  # noqa: E402

OUT_ROOT = REPO / "local_only/lt/renewable-capacity"


def main(argv=None) -> int:
    from atlas_pipelines.core.hashing import sha256_bytes

    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--year", type=int, required=True)
    ap.add_argument("--fit", type=Path, required=True)
    ap.add_argument("--model-meta", type=Path, required=True)
    args = ap.parse_args(argv)
    cfg = yaml.safe_load((REPO / "config/lt/vre_check.yaml").read_text())
    fit_bytes = args.fit.read_bytes()
    fit = json.loads(fit_bytes)
    if fit["fit_year"] not in cfg["fit_years"]:
        raise SystemExit(f"{args.fit}: fit year {fit['fit_year']} is not in {cfg['fit_years']}")
    if not fit.get("capacity_year"):
        raise SystemExit(f"{args.fit}: factors were not fitted on IRENA-scaled capacities")
    meta = json.loads(args.model_meta.read_text())
    if "vre_buses_by_country" not in meta:
        raise SystemExit(f"{args.model_meta}: export lacks the bus list (re-export with lt-vre-export-2)")

    files = sorted(REPO.glob(cfg["irena"]["raw_glob"]))
    if not files:
        raise SystemExit("no IRENASTAT download")
    f = files[-1]
    rec = json.loads(f.with_name(f.name + ".meta.json").read_text())
    data = f.read_bytes()
    if rec.get("outcome") != "succeeded" or rec.get("sha256") != sha256_bytes(data):
        raise SystemExit(f"{f}: receipt mismatch; not used")
    target = v.irena_totals(data.decode("utf-8-sig"), cfg["irena"]["names"], cfg["irena"]["technology"], args.year)
    countries = sorted(meta["vre_buses_by_country"])
    missing = sorted(c for c in countries if c not in cfg["irena"]["names"])
    if missing:
        raise SystemExit(f"model countries without an IRENA name in config/lt/vre_check.yaml: {missing}")

    accepted = {z: {t: fit["k"][z][t] for t, d in ds.items() if d == "fitted"} for z, ds in fit["decision"].items()}
    rows, source = v.factor_rows(fit["k"], {z: c["buses"] for z, c in cfg["zones"].items()},
                                 meta["vre_buses_by_country"], list(cfg["techs"]), accepted=accepted)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    out = OUT_ROOT / f"y{args.year}-{stamp}"
    out.mkdir(parents=True, exist_ok=False)
    with (out / "targets.csv").open("w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["country", "tech", "target_mw"])
        for (c, t), mw in sorted(target.items()):
            if c in countries:
                w.writerow([c, t, repr(mw)])
    with (out / "factors.csv").open("w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["bus", "tech", "k"])
        for b, t, k in rows:
            w.writerow([b, t, repr(float(k))])
    manifest = {"code_version": v.CODE_VERSION, "year": args.year,
                "irena": {"file": f.relative_to(REPO).as_posix(), "sha256": rec["sha256"]},
                "fit": {"file": str(args.fit), "sha256": "sha256:" + hashlib.sha256(fit_bytes).hexdigest(),
                        "fit_year": fit["fit_year"], "capacity_year": fit["capacity_year"],
                        "profile_overrides": fit.get("profile_overrides")},
                "techs": {t: c["carriers"] for t, c in cfg["techs"].items()},
                "factor_source": source,
                "countries_without_target": {t: [c for c in countries if (c, t) not in target] for t in cfg["techs"]}}
    (out / "manifest.json").write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(f"{sum(1 for k in target if k[0] in countries)} targets, {len(rows)} bus factors -> {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
