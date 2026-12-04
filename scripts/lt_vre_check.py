"""Offline: compare model wind and solar availability with ENTSO-E observed output per zone and technology.

Why: ADR-E11 (renewable input check). The model side is scripts/lt_vre_model_export.py's CSV; the
observed side is the lake (zones marked `observed: lake`: silver.generation__entsoe_<zone>, read
through the current-partition pointer and hash-checked) and the owner-run neighbour fetch
(`observed: fetch`: local_only/lt/raw/entsoe-vre-*/, each file checked against its receipt).
Run with the pipelines venv from the repo root:

  python scripts/lt_vre_check.py --model DIR --year 2023 [--raw-dir DIR] [--zones DE_LU ES ...]

Writes DIR/vre_check-<year>.json and prints one row per zone and technology.
Invariants: only hours with every sub-interval observed are compared (missing stays missing; counts
are reported); a zone without observed data is reported as such, never compared against zeros;
numbers come only from the files named in the report.
"""
import argparse
import json
import sys
from collections import defaultdict
from datetime import date, datetime, timedelta
from pathlib import Path

import numpy as np
import polars as pl
import yaml

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "pipelines"))
sys.path.insert(0, str(REPO / "scripts"))
from atlas_pipelines.lt import vre_check as v  # noqa: E402

RAW_ROOT = REPO / "local_only/lt/raw"


def lake_hourly(zone: str, year: int, psr: dict[str, str]) -> tuple[dict, dict]:
    """({tech: {naive UTC hour: MW}}, coverage) from silver generation for every local day of the year."""
    from lt_calibrate import one_file

    tech_of = {p: t for t, p in psr.items()}
    sums = defaultdict(lambda: defaultdict(float))
    minutes_of: dict[str, set] = defaultdict(set)
    missing_days, files = [], []
    d = date(year, 1, 1)
    while d.year == year:
        try:
            f = one_file("silver", f"generation__entsoe_{zone.lower()}", d.isoformat())
        except ValueError:
            missing_days.append(d.isoformat())
            d += timedelta(days=1)
            continue
        files.append(f.relative_to(REPO).as_posix())
        df = pl.read_parquet(f, columns=["interval_start_utc", "interval_minutes", "source_type", "direction",
                                         "kind", "generation_mw"])
        df = df.filter((pl.col("kind") == "actual") & (pl.col("direction") == "generation")
                       & pl.col("source_type").is_in(list(tech_of)))
        for a, m, code, mw in df.select("interval_start_utc", "interval_minutes", "source_type", "generation_mw").iter_rows():
            tech = tech_of[code]
            sums[tech][a.replace(tzinfo=None)] += mw     # several series of one type are summed
            minutes_of[tech].add(m)
        d += timedelta(days=1)
    out, partial = {}, {}
    for tech, series in sums.items():
        hours = defaultdict(list)
        for t, x in series.items():
            hours[t.replace(minute=0)].append(x)
        # Resolution can change during a year (ENTSO-E moved zones to 15 min); an hour is complete
        # when its intervals cover 60 minutes at the resolution its own values were published in.
        per_hour = {h: len(x) for h, x in hours.items()}
        ok = {h for h, k in per_hour.items() if any(k == 60 // m for m in minutes_of[tech])}
        out[tech] = {h: sum(hours[h]) / per_hour[h] for h in ok}
        partial[tech] = len(hours) - len(ok)
    return out, {"source": "lake", "missing_days": missing_days, "files": len(files), "partial_hours": partial}


def fetched_hourly(zone: str, year: int, raw: Path, psr: dict[str, str]) -> tuple[dict, dict]:
    from atlas_pipelines.core.hashing import sha256_bytes
    from atlas_pipelines.sources.entsoe import day_ahead as da
    from atlas_pipelines.sources.entsoe import load

    out, cov = defaultdict(dict), {"source": raw.relative_to(REPO).as_posix(), "files": [], "no_data": [],
                                   "integrity_failures": [], "partial_hours": defaultdict(int)}
    for meta_path in sorted(raw.glob(f"{zone}_{year}_w*_A75_A16.meta.json")):
        meta = json.loads(meta_path.read_text())
        body = meta_path.with_name(meta_path.name.replace(".meta.json", ".xml"))
        data = body.read_bytes() if body.exists() else b""
        if meta.get("outcome") != "succeeded" or meta.get("sha256") != sha256_bytes(data):
            cov["integrity_failures"].append(meta_path.name)
            continue
        doc = load.parse_document(data)
        if isinstance(doc, da.Acknowledgement):     # ENTSO-E: no data for this type and period
            cov["no_data"].append(f"{meta_path.name}: {doc.code} {doc.text}")
            continue
        got, partial = v.hourly_generation(doc, meta["eic"], {meta["tech"]: meta["psr"]})
        for tech, series in got.items():
            # windows carry one day of margin; keep the year's own hours (windows of one year abut)
            out[tech].update({h: x for h, x in series.items() if h.year == year})
            cov["partial_hours"][tech] += partial[tech]
        cov["files"].append(body.name)
    cov["partial_hours"] = dict(cov["partial_hours"])
    return dict(out), cov


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--model", type=Path, required=True, help="directory with vre_model.csv")
    ap.add_argument("--year", type=int, required=True)
    ap.add_argument("--raw-dir", type=Path, help="neighbour fetch directory (default: newest entsoe-vre-*)")
    ap.add_argument("--zones", nargs="*")
    args = ap.parse_args(argv)
    cfg = yaml.safe_load((REPO / "config/lt/vre_check.yaml").read_text())
    psr = {t: c["psr"] for t, c in cfg["techs"].items()}
    raw = args.raw_dir or max((p for p in RAW_ROOT.glob("entsoe-vre-*") if p.is_dir()), key=lambda p: p.name, default=None)
    meta = json.loads((args.model / "vre_model.json").read_text())
    m = pl.read_csv(args.model / "vre_model.csv", try_parse_dates=True)
    rows, report = [], {"code_version": v.CODE_VERSION, "year": args.year, "model": meta, "zones": {}}
    for zone, z in cfg["zones"].items():
        if args.zones and zone not in args.zones:
            continue
        if z["observed"] == "lake":
            obs, cov = lake_hourly(zone, args.year, psr)
        elif raw is None:
            report["zones"][zone] = {"coverage": {"source": None, "note": "no entsoe-vre fetch directory"}}
            continue
        else:
            obs, cov = fetched_hourly(zone, args.year, raw, psr)
        res = {}
        for tech in psr:
            mz = m.filter((pl.col("zone") == zone) & (pl.col("tech") == tech))
            if mz.height == 0 or not obs.get(tech):
                res[tech] = {"note": "no model rows" if mz.height == 0 else "no observed hours"}
                continue
            model = {t: (a, c) for t, a, c in mz.select("snapshot_utc", "available_mw", "capacity_mw").iter_rows()}
            hours = sorted(set(model) & set(obs[tech]))
            o = np.array([obs[tech][h] for h in hours])
            a = np.array([model[h][0] for h in hours])
            r = v.compare(o, a, float(mz["capacity_mw"][0]))
            r["model_hours_without_observation"] = len(model) - len(hours)
            res[tech] = r
            rows.append({"zone": zone, "tech": tech, "hours": r["hours"], "model_cap_gw": r["model_capacity_mw"] / 1e3,
                         "obs_mean_gw": r["observed_mean_mw"] / 1e3, "model_mean_gw": r["model_mean_mw"] / 1e3,
                         "model/obs": r["energy_ratio"], "obs_p99_gw": r["observed_p99_mw"] / 1e3,
                         "model_p99_gw": r["model_p99_mw"] / 1e3, "obs_peak_cf": r["observed_peak_cf"],
                         "model_peak_cf": r["model_peak_cf"], "corr": r["correlation"]})
        report["zones"][zone] = {"coverage": cov, "techs": res}
    out = args.model / f"vre_check-{args.year}.json"
    out.write_text(json.dumps(report, indent=2, sort_keys=True, default=str) + "\n", encoding="utf-8")
    pl.Config.set_tbl_rows(100); pl.Config.set_tbl_cols(20); pl.Config.set_tbl_width_chars(250)
    pl.Config.set_tbl_formatting("ASCII_MARKDOWN"); pl.Config.set_float_precision(2)
    print(pl.DataFrame(rows) if rows else "no comparable zone/technology")
    for zone, zr in report["zones"].items():
        c = zr["coverage"]
        if c.get("missing_days") or c.get("integrity_failures") or c.get("note"):
            print(f"{zone}: missing days {len(c.get('missing_days', []))}, integrity failures "
                  f"{len(c.get('integrity_failures', []))} {c.get('note', '')}")
    print(f"written to {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
