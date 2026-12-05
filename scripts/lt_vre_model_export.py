"""Export a solved hindcast network's wind and solar output per zone and technology (E3 input check).

Why: scripts/lt_vre_check.py compares model available output with ENTSO-E observed output per zone
and technology (ADR-E11); the network can only be read in the PyPSA-Eur environment, the observed
data only in the pipelines venv, so this step writes a plain CSV between them.
Run with the LT environment's Python (local_only/lt/pypsa-eur/.pixi/envs/default/python.exe -I -X utf8):

  python scripts/lt_vre_model_export.py NETWORK OUT_DIR [--profile CARRIER=PROFILE.nc ...]

--profile replaces a carrier's per-unit availability with a rebuilt profile file (e.g. smoothed
wind power curves) before export; capacities stay those of the network. Used to test an input
change without a re-solve; such an export describes availability only (dispatch is that of the
original solve and is written as empty).

Writes OUT_DIR/vre_model.csv (snapshot_utc, zone, country, tech, available_mw, dispatch_mw, capacity_mw)
and OUT_DIR/vre_model.json (network SHA-256, profile overrides, every country's capacity per tech,
buses per zone, carriers per tech).
Invariants: every configured bus and carrier that exists is included; a zone whose buses carry none
of a tech's carriers gets no rows for it (never zeros); a profile must cover every network snapshot.
"""
import argparse
import hashlib
import json
import sys
from pathlib import Path

import numpy as np
import pypsa
import xarray as xr
import yaml

REPO = Path(__file__).resolve().parents[1]
EXPORT_VERSION = "lt-vre-export-2"


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def profile_override(n, carrier: str, path: Path):
    """Per-unit availability of `carrier` generators from a PyPSA-Eur profile file (one bin per bus)."""
    ds = xr.open_dataset(path)
    if ds.sizes.get("bin", 1) != 1 or ds.sizes.get("year", 1) != 1:
        raise ValueError(f"{path.name}: expected one bin and one year")
    prof = ds["profile"].isel(year=0, bin=0).to_pandas()          # time x bus
    gens = n.generators[n.generators.carrier == carrier]
    missing_t = n.snapshots.difference(prof.index)
    if len(missing_t):
        raise ValueError(f"{path.name}: {len(missing_t)} network snapshots not in the profile")
    missing_b = set(gens.bus) - set(prof.columns)
    if missing_b:
        raise ValueError(f"{path.name}: buses {sorted(missing_b)} not in the profile")
    return prof.loc[n.snapshots, gens.bus.values].set_axis(gens.index, axis=1)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("network", type=Path)
    ap.add_argument("out_dir", type=Path)
    ap.add_argument("--profile", action="append", default=[], help="CARRIER=PATH.nc")
    args = ap.parse_args(argv)
    cfg = yaml.safe_load((REPO / "config/lt/vre_check.yaml").read_text())
    n = pypsa.Network(str(args.network))
    pmax = n.get_switchable_as_dense("Generator", "p_max_pu")
    overrides = {}
    for spec in args.profile:
        carrier, path = spec.split("=", 1)
        p = profile_override(n, carrier, Path(path))
        pmax.loc[:, p.columns] = p.values
        overrides[carrier] = {"file": str(Path(path)), "sha256": sha256(Path(path))}
    rows = []
    country_of = n.generators.bus.map(n.buses.country)
    for zone, z in cfg["zones"].items():
        for tech, t in cfg["techs"].items():
            # one row set per country inside the zone (DE_LU = DE + LU): capacity totals are national
            sel = n.generators.bus.isin(z["buses"]) & n.generators.carrier.isin(t["carriers"])
            for country in sorted(set(country_of[sel])):
                g = n.generators[sel & (country_of == country)]
                avail = (pmax[g.index] * g.p_nom_opt).sum(axis=1)
                disp = None if overrides.keys() & set(g.carrier) else n.generators_t.p[g.index].sum(axis=1)
                cap = float(g.p_nom_opt.sum())
                for i, ts in enumerate(n.snapshots):
                    d = "" if disp is None else repr(float(disp.iloc[i]))
                    rows.append(f"{ts.strftime('%Y-%m-%d %H:%M:%S')},{zone},{country},{tech},"
                                f"{float(avail.iloc[i])!r},{d},{cap!r}")
    # every country's total per technology (all its buses, configured or not): the denominator when
    # capacities are scaled to national statistics
    country_cap = {}
    for tech, t in cfg["techs"].items():
        g = n.generators[n.generators.carrier.isin(t["carriers"])]
        for c, mw in g.p_nom_opt.groupby(country_of[g.index]).sum().items():
            country_cap.setdefault(c, {})[tech] = float(mw)
    # every bus carrying a configured carrier, by country: factor files must cover all of them
    allc = sum((t["carriers"] for t in cfg["techs"].values()), [])
    g = n.generators[n.generators.carrier.isin(allc)]
    vre_buses = {c: sorted(set(b)) for c, b in g.bus.groupby(country_of[g.index])}
    if not np.isfinite(pmax.values).all():
        raise ValueError("non-finite availability")
    args.out_dir.mkdir(parents=True, exist_ok=True)
    (args.out_dir / "vre_model.csv").write_text(
        "snapshot_utc,zone,country,tech,available_mw,dispatch_mw,capacity_mw\n" + "\n".join(rows) + "\n", encoding="utf-8")
    meta = {"export_version": EXPORT_VERSION, "network": str(args.network), "network_sha256": sha256(args.network),
            "snapshots": len(n.snapshots), "profile_overrides": overrides, "country_capacity_mw": country_cap,
            "vre_buses_by_country": vre_buses,
            "zones": {k: z["buses"] for k, z in cfg["zones"].items()},
            "techs": {k: t["carriers"] for k, t in cfg["techs"].items()}}
    (args.out_dir / "vre_model.json").write_text(json.dumps(meta, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(f"{len(rows)} rows -> {args.out_dir / 'vre_model.csv'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
