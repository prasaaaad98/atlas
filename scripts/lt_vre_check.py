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
    ap.add_argument("--capacity-year", type=int,
                    help="scale each country's capacity to its IRENASTAT total of this year (ADR-E11)")
    ap.add_argument("--fit-out", type=Path, help="write per zone/tech energy factors k (fit years only)")
    ap.add_argument("--factors", type=Path, help="apply per zone/tech factors k from a --fit-out file")
    args = ap.parse_args(argv)
    cfg = yaml.safe_load((REPO / "config/lt/vre_check.yaml").read_text())
    psr = {t: c["psr"] for t, c in cfg["techs"].items()}
    raw = args.raw_dir or max((p for p in RAW_ROOT.glob("entsoe-vre-*") if p.is_dir()), key=lambda p: p.name, default=None)
    meta = json.loads((args.model / "vre_model.json").read_text())
    m = pl.read_csv(args.model / "vre_model.csv", try_parse_dates=True)
    rows, report = [], {"code_version": v.CODE_VERSION, "year": args.year, "model": meta, "zones": {}}
    scales = {}
    if args.capacity_year:
        from atlas_pipelines.core.hashing import sha256_bytes
        irena_files = sorted(REPO.glob(cfg["irena"]["raw_glob"]))
        if not irena_files:
            raise SystemExit("no IRENASTAT download; run scripts/lt_irena_capacity_fetch.py fetch")
        f = irena_files[-1]
        rec = json.loads(f.with_name(f.name + ".meta.json").read_text())
        data = f.read_bytes()
        if rec.get("outcome") != "succeeded" or rec.get("sha256") != sha256_bytes(data):
            raise SystemExit(f"{f}: receipt mismatch; not used")
        target = v.irena_totals(data.decode("utf-8-sig"), cfg["irena"]["names"], cfg["irena"]["technology"],
                                args.capacity_year)
        model_mw = {(c, t): mw for c, techs in meta["country_capacity_mw"].items() for t, mw in techs.items()}
        scales, refused = v.capacity_scales(model_mw, target)
        report["capacity"] = {"source": f.relative_to(REPO).as_posix(), "sha256": rec["sha256"],
                              "year": args.capacity_year, "irena_mw": {f"{c}|{t}": x for (c, t), x in target.items()},
                              "scales": {f"{c}|{t}": x for (c, t), x in scales.items()}, "refused": refused}
    factors = json.loads(args.factors.read_text())["k"] if args.factors else {}
    if args.fit_out and args.year not in cfg["fit_years"]:
        raise SystemExit(f"{args.year} is not a fit year {cfg['fit_years']}; factors are learned on fit years only")
    if args.factors:
        report["factors"] = {"file": str(args.factors), "k": factors}
    fitted = {}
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
            # per-country scale to the national total (1.0 where no scaling was asked or possible),
            # then the zone's energy factor k when applying fitted factors
            scale = pl.Series([scales.get((c, tech), 1.0) for c in mz["country"]]) if scales else pl.lit(1.0)
            mz = mz.with_columns((pl.col("available_mw") * scale).alias("available_mw"),
                                 (pl.col("capacity_mw") * scale).alias("capacity_mw"))
            cap = float(mz.group_by("country").agg(pl.col("capacity_mw").first())["capacity_mw"].sum())
            k = factors.get(zone, {}).get(tech, 1.0)
            model = dict(mz.group_by("snapshot_utc").agg(pl.col("available_mw").sum() * k).iter_rows())
            hours = sorted(set(model) & set(obs[tech]))
            o = np.array([obs[tech][h] for h in hours])
            a = np.array([model[h] for h in hours])
            r = v.compare(o, a, cap)
            r["factor_applied"] = k
            if args.fit_out:
                try:
                    r["fitted_k"] = fitted.setdefault(zone, {})[tech] = v.energy_factor(o, a)
                except ValueError as e:   # e.g. no observed offshore output: no factor, recorded
                    r["fitted_k"] = None
                    r["no_factor"] = str(e)
            r["model_hours_without_observation"] = len(model) - len(hours)
            res[tech] = r
            rows.append({"zone": zone, "tech": tech, "hours": r["hours"], "model_cap_gw": r["model_capacity_mw"] / 1e3,
                         "obs_mean_gw": r["observed_mean_mw"] / 1e3, "model_mean_gw": r["model_mean_mw"] / 1e3,
                         "model/obs": r["energy_ratio"], "obs_p99_gw": r["observed_p99_mw"] / 1e3,
                         "model_p99_gw": r["model_p99_mw"] / 1e3, "obs_peak_cf": r["observed_peak_cf"],
                         "model_peak_cf": r["model_peak_cf"], "corr": r["correlation"]})
        report["zones"][zone] = {"coverage": cov, "techs": res}
    tag = (f"-cap{args.capacity_year}" if args.capacity_year else "") + ("-k" if args.factors else "")
    out = args.model / f"vre_check-{args.year}{tag}.json"
    if args.fit_out:
        if args.zones:
            raise SystemExit("--fit-out needs every configured zone (the fallback is a median over zones)")
        fits = {z: {t: {"k": r.get("fitted_k"), "observed_peak_cf": r.get("observed_peak_cf")}
                    for t, r in zr.get("techs", {}).items() if "fitted_k" in r}
                for z, zr in report["zones"].items()}
        selected, decision = v.select_factors(fits, cfg["fit"]["min_observed_peak_cf"])
        args.fit_out.write_text(json.dumps({"code_version": v.CODE_VERSION, "fit_year": args.year,
                                            "capacity_year": args.capacity_year, "model": meta["network_sha256"],
                                            "profile_overrides": meta["profile_overrides"], "fit": cfg["fit"],
                                            "raw_fits": fitted, "decision": decision, "k": selected},
                                           indent=2, sort_keys=True) + "\n", encoding="utf-8")
        print(f"factors written to {args.fit_out}")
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
