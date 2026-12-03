"""Fetch observed weekly hydro reservoir filling (ENTSO-E 16.1.D) for the LT model zones.

Why: the full-year rolling-horizon run needs observed reservoir levels to start each window and
to set its end target (docs/architecture/lt-e2-hydro-reservoirs.md). Run with the pipelines venv
from the repo root.

  fetch  OWNER-RUN, network, ENTSOE_TOKEN (env or .env; never printed): one request per area and
         calendar year (config/lt/hydro_reservoirs.yaml: 19 zones + 2 country cross-checks, 11 years
         = 231 requests, about 4 minutes at the entsoe limit of 60/min). Saves every response
         unchanged with a .meta.json (redacted URL, status, outcome class, SHA-256) into a new
         local_only/lt/raw/entsoe-hydro-reservoirs-<utc stamp>/ directory; never overwrites.
         --dry-run lists the requests without network. --only SE02AC:2016,PT00AC:2024 re-requests just
         those (label:year) into a new directory; the build reads every fetch directory and uses, per
         request, the newest response that succeeded.

  fetch-generation  OWNER-RUN, network, ENTSOE_TOKEN: observed reservoir hydro generation (16.1.B&C,
         A75/A16, psrType B12) per zone and calendar year (config `generation`: 15 zones x 4 years =
         60 requests, about 1 minute plus download time; each response is up to a few MB). Saved
         unchanged with receipts into a new local_only/lt/raw/entsoe-hydro-generation-<utc stamp>/.
         Same --dry-run and --only options as fetch. --ror: run-of-river (config run_of_river, B11)
         into local_only/lt/raw/entsoe-hydro-ror-<utc stamp>/ (comparison only, not a model input).
  build-inflow  offline, after build and fetch-generation: hourly reservoir generation (complete
         hours only) -> local-week MWh -> implied weekly inflow = change in stored energy + generation
         - pumping, under both readings of the weekly value (level at week end / week start). Writes
         inflow_weekly.csv, inflow_monthly.csv and inflow_report.json next to targets.csv. Weeks
         without complete inputs are omitted and counted, never filled.
  build-inflow-shape --year Y  offline, after scripts/lt_hydro_inflow_compare.py: monthly factors
         (observed share / model share) for zones passing config inflow_shape -> inflow_shape_Y.csv,
         read by PyPSA-Eur patch 0008 (config atlas.hydro_inflow_shape.file).
  build-inflow-rebalance --year Y  offline, after the compare script: within-country zonal rebalance
         (config inflow_shape.rebalance) plus the shape rule on the rebalanced totals ->
         inflow_shape_Y_rebalanced.csv for patch 0008. Needs complete observed B11/B12 years.
  build  offline: verifies each saved file against its SHA-256, parses local calendar weeks, merges
         years (a boundary week must agree), checks NO/SE zone sums against the country totals and
         writes local_only/lt/hydro-reservoirs/<newest raw dir>/targets.csv (zone, week, stored MWh,
         fraction of the 2015-2025 maximum) plus report.json. Nothing is filled: unpublished zones and
         weeks are listed in the report.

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
OUT_ROOT = REPO / "local_only/lt/hydro-reservoirs"


def load_config() -> dict:
    cfg = yaml.safe_load((REPO / "config/lt/hydro_reservoirs.yaml").read_text())
    if cfg.get("version") != 1:
        raise ValueError("config/lt/hydro_reservoirs.yaml: unsupported version")
    return cfg


def requests(cfg: dict) -> list[tuple[str, str, int]]:
    """(label, eic, year): model zones first, then the country cross-checks."""
    areas = [(z, v["eic"]) for z, v in cfg["zones"].items()] + [(c, v["eic"]) for c, v in cfg["cross_check"].items()]
    return [(label, eic, y) for label, eic in areas for y in cfg["years"]]


def generation_requests(cfg: dict, section: str = "generation") -> list[tuple[str, str, int]]:
    g = cfg[section]
    unknown = sorted(set(g["zones"]) - set(cfg["zones"]))
    if unknown:
        raise ValueError(f"generation zones not in zones: {unknown}")
    return [(z, cfg["zones"][z]["eic"], y) for z in g["zones"] for y in g["years"]]


# Raw directory prefix per config section (B11 kept apart so B12 builds never see it).
GEN_SECTIONS = {"generation": "entsoe-hydro-generation", "run_of_river": "entsoe-hydro-ror"}


def fetch_generation(args) -> int:
    cfg = load_config()
    section = "run_of_river" if args.ror else "generation"
    psr = cfg[section]["psr_type"]
    return _fetch(args, generation_requests(cfg, section), GEN_SECTIONS[section],
                  lambda eic, y: h.generation_params(eic, y, psr), f"A75_A16_{psr}",
                  f"16.1.B&C Actual Generation per Production Type (A75/A16, psrType {psr})")


def fetch(args) -> int:
    return _fetch(args, requests(load_config()), "entsoe-hydro-reservoirs", h.request_params, "A72_A16",
                  "16.1.D Aggregated Filling Rate of Water Reservoirs and Hydro Storage Plants (A72/A16)")


def _fetch(args, reqs, dir_prefix, params, suffix, item) -> int:
    from atlas_pipelines.cli import _load_dotenv
    from atlas_pipelines.core.hashing import sha256_bytes
    from atlas_pipelines.core.http import RateLimiter, http_get
    from atlas_pipelines.core.limits import load_limit
    from atlas_pipelines.core.markets import iso_utc
    from atlas_pipelines.sources.entsoe import day_ahead as da

    if args.only:
        wanted = {tuple(x.split(":")) for x in args.only.split(",")}
        reqs = [r for r in reqs if (r[0], str(r[2])) in wanted]
        if len(reqs) != len(wanted):
            print(f"--only names requests not in the config: {sorted(wanted - {(r[0], str(r[2])) for r in reqs})}")
            return 2
    print(f"{len(reqs)} requests")
    if args.dry_run:
        for label, eic, y in reqs:
            print(f"  {label} {y}  {params(eic, y)}")
        return 0
    _load_dotenv(REPO / ".env", ("ENTSOE_TOKEN",))
    token = os.environ.get("ENTSOE_TOKEN")
    if not token:
        print("ENTSOE_TOKEN is not set (environment or .env)")
        return 2
    out = RAW_ROOT / f"{dir_prefix}-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
    out.mkdir(parents=True, exist_ok=False)
    limiter = RateLimiter(load_limit("entsoe", REPO / "config" / "limits").rpm)
    failures = 0
    for label, eic, y in reqs:
        res = http_get(da.BASE_URL, {**params(eic, y), "securityToken": token},
                       limiter=limiter, secret_params=("securityToken",))
        print(f"{label} {y}: {res.status} {res.outcome} {res.error_class or ''}")
        stem = f"{label}_{y}_{suffix}"
        meta = {"source": "entsoe", "label": label, "eic": eic, "year": y, "item": item,
                "url": res.url_redacted, "http_status": res.status, "outcome": res.outcome,
                "error_class": res.error_class, "detail": res.detail,
                "fetched_at": iso_utc(datetime.now(timezone.utc)), "code_version": h.CODE_VERSION}
        if res.outcome != "unknown":
            (out / f"{stem}.xml").write_bytes(res.body)
            meta.update(sha256=sha256_bytes(res.body), bytes=len(res.body))
        (out / f"{stem}.meta.json").write_text(json.dumps(meta, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        failures += res.outcome != "succeeded"
    # A zone with no published data answers HTTP 200 with a no-data acknowledgement (saved, outcome
    # succeeded); the build lists it rather than treating it as an error here.
    print(f"saved to {out}  (failed or unknown: {failures}); send the output to Claude for the build step"
          + ("; retry failures with ONLY=<label>:<year>,..." if failures else ""))
    return 0


def latest_responses(cfg: dict, prefix: str = "entsoe-hydro-reservoirs", reqs=None,
                     suffix: str = "A72_A16") -> tuple[list[Path], dict, list[dict]]:
    """Per (label, year): the newest saved response with outcome succeeded (HTTP 200: data or a
    no-data acknowledgement). Requests with none (network or server error) are returned as failures."""
    dirs = sorted(RAW_ROOT.glob(f"{prefix}-*"))
    if not dirs:
        raise FileNotFoundError(f"no {prefix}-* fetch directory; run the fetch first")
    chosen, failed = {}, []
    for label, _, y in (requests(cfg) if reqs is None else reqs):
        stem = f"{label}_{y}_{suffix}"
        for d in reversed(dirs):
            meta_path = d / f"{stem}.meta.json"
            if not (meta_path.exists() and (d / f"{stem}.xml").exists()):
                continue
            meta = json.loads(meta_path.read_text(encoding="utf-8"))
            if meta["outcome"] == "succeeded":
                chosen[(label, y)] = (d / f"{stem}.xml", meta)
                break
        else:
            failed.append({"label": label, "year": y, "reason": "no successful response (network or server error); retry with --only"})
    return dirs, chosen, failed


def build(args) -> int:
    import csv
    from atlas_pipelines.core.hashing import sha256_bytes

    cfg = load_config()
    dirs, chosen, failed = latest_responses(cfg)
    tz = {lbl: v.get("week_tz", cfg["week_tz"]) for lbl, v in {**cfg["zones"], **cfg["cross_check"]}.items()}
    eic = {lbl: v["eic"] for lbl, v in {**cfg["zones"], **cfg["cross_check"]}.items()}
    per_label: dict[str, list] = {}
    no_data: dict[str, list[int]] = {}
    problems, integrity = [], []
    for (label, y), (path, meta) in sorted(chosen.items()):
        raw = path.read_bytes()
        if sha256_bytes(raw) != meta.get("sha256"):
            integrity.append(str(path.relative_to(REPO)))
            continue
        w = h.parse_weekly(raw, eic[label], tz[label])
        if w.no_data:
            no_data.setdefault(label, []).append(y)
        elif w.problem:
            problems.append({"label": label, "year": y, "file": str(path.relative_to(REPO)), "problem": w.problem})
        else:
            per_label.setdefault(label, []).append(w.values)
    if integrity:
        print(f"SHA-256 mismatch, refusing to build: {integrity}")
        return 1
    merged, zones_report = {}, {}
    for label, docs in per_label.items():
        values, conflicts = h.merge(docs)
        merged[label] = values
        zones_report[label] = {"weeks": len(values), "first_week_utc": min(values).isoformat(),
                               "last_week_utc": max(values).isoformat(), "conflicting_weeks_dropped": conflicts,
                               "missing_weeks": [w.isoformat() for w in h.missing_weeks(values, tz[label])],
                               "no_data_years": no_data.get(label, [])}
    checks = {c: h.cross_check(merged, merged.get(c, {}), v["zones"]) for c, v in cfg["cross_check"].items()}
    out = OUT_ROOT / dirs[-1].name
    out.mkdir(parents=True, exist_ok=True)
    rows = []
    for zone in cfg["zones"]:
        if zone not in merged:
            zones_report[zone] = {"weeks": 0, "no_data_years": no_data.get(zone, []),
                                  "used": False, "reason": "no published values"}
            continue
        frac, peak, peak_week = h.fractions(merged[zone])
        zones_report[zone].update(used=True, max_observed_mwh=peak, max_observed_week_utc=peak_week.isoformat())
        for w in sorted(merged[zone]):
            rows.append({"zone": zone, "area": cfg["zones"][zone]["area"], "week_start_utc": w.isoformat(),
                         "week_end_utc": h._next_week(w, tz[zone]).replace(tzinfo=None).isoformat(),
                         "stored_mwh": merged[zone][w], "fraction_of_max": round(frac[w], 6)})
    with open(out / "targets.csv", "w", newline="", encoding="utf-8") as f:
        wr = csv.DictWriter(f, fieldnames=list(rows[0]))
        wr.writeheader()
        wr.writerows(rows)
    report = {"code_version": h.CODE_VERSION, "raw_dirs": [str(d.relative_to(REPO)) for d in dirs],
              "files": {f"{k[0]}:{k[1]}": {"file": str(p.relative_to(REPO)), "sha256": m.get("sha256")}
                        for k, (p, m) in sorted(chosen.items())},
              "failed_requests": failed, "parse_problems": problems, "cross_checks": checks, "zones": zones_report}
    (out / "report.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    for zone, r in zones_report.items():
        if zone in cfg["zones"]:
            print(f"{zone}: weeks={r['weeks']} used={r.get('used')} missing={len(r.get('missing_weeks', []))} "
                  f"max={r.get('max_observed_mwh')} no_data_years={len(r['no_data_years'])}")
    print(f"cross-checks: {checks}")
    print(f"failed requests: {[(x['label'], x['year']) for x in failed]}; parse problems: {len(problems)}")
    print(f"wrote {out / 'targets.csv'} ({len(rows)} rows) and report.json")
    return 1 if problems else 0


def build_inflow(args) -> int:
    """Implied weekly inflow per zone from the newest reservoir build (stored MWh per local week) and
    the newest successful generation response per zone and year. See the module docstring."""
    import csv
    from collections import defaultdict
    from datetime import timedelta
    from atlas_pipelines.core.hashing import sha256_bytes

    cfg = load_config()
    g_cfg = cfg["generation"]
    builds = sorted(d for d in OUT_ROOT.glob("entsoe-hydro-reservoirs-*") if (d / "targets.csv").exists())
    if not builds:
        print("no reservoir build (targets.csv); run build first")
        return 1
    out = builds[-1]
    storage: dict[str, dict] = defaultdict(dict)
    with open(out / "targets.csv", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            storage[r["zone"]][datetime.fromisoformat(r["week_start_utc"])] = float(r["stored_mwh"])
    dirs, chosen, failed = latest_responses(cfg, "entsoe-hydro-generation", generation_requests(cfg),
                                            f"A75_A16_{g_cfg['psr_type']}")
    gen_docs, pump_docs, no_data, problems, incomplete = defaultdict(list), defaultdict(list), defaultdict(list), [], {}
    for (zone, y), (path, meta) in sorted(chosen.items()):
        raw = path.read_bytes()
        if sha256_bytes(raw) != meta.get("sha256"):
            print(f"SHA-256 mismatch, refusing to build: {path}")
            return 1
        r = h.parse_generation(raw, cfg["zones"][zone]["eic"], g_cfg["psr_type"])
        if r.no_data:
            no_data[zone].append(y)
        elif r.problem:
            problems.append({"zone": zone, "year": y, "file": str(path.relative_to(REPO)), "problem": r.problem})
        else:
            gen_docs[zone].append(r.generation)
            if r.pumping:
                pump_docs[zone].append(r.pumping)
            incomplete[f"{zone}:{y}"] = len(r.incomplete)
    weekly_rows, monthly_rows, zones_report = [], [], {}
    for zone in g_cfg["zones"]:
        tz = cfg["zones"][zone].get("week_tz", cfg["week_tz"])
        if zone not in gen_docs or zone not in storage:
            zones_report[zone] = {"used": False, "no_data_years": no_data.get(zone, []),
                                  "reason": "no published generation" if zone not in gen_docs else "no stored-energy weeks"}
            continue
        hours, conflicts = h.merge_hours(gen_docs[zone])
        pump_hours = h.merge_hours(pump_docs[zone])[0] if zone in pump_docs else None
        lo, hi = min(hours), max(hours)
        weeks = sorted(w for w in storage[zone] if lo - timedelta(days=8) <= w <= hi)
        gw = h.weekly_energy(hours, weeks, tz)
        pw = h.weekly_energy(pump_hours, weeks, tz) if pump_hours is not None else None
        rep = {"used": True, "hour_conflicts_dropped": len(conflicts), "incomplete_hours": {
            k: v for k, v in incomplete.items() if k.startswith(zone)}, "pumping_published": pw is not None,
            "weeks_with_incomplete_generation": [w.isoformat() for w, v in gw.items() if v["mwh"] is None]}
        for reading in ("end", "start"):
            inflow = h.implied_inflow(storage[zone], gw, pw, tz, reading)
            rep[f"negative_weeks_{reading}"] = sum(v < 0 for v in inflow.values())
            for w, v in sorted(inflow.items()):
                end = h._next_week(w, tz).replace(tzinfo=None)
                weekly_rows.append({"zone": zone, "reading": reading, "week_start_utc": w.isoformat(),
                                    "week_end_utc": end.isoformat(), "generation_mwh": round(gw[w]["mwh"], 3),
                                    "pumping_mwh": round(pw[w]["mwh"], 3) if pw else "",
                                    "implied_inflow_mwh": round(v, 3)})
            # Monthly totals for comparing seasonal shape with the model: a week's inflow is shared
            # over its hours in equal parts (an aggregation for shape only; weekly values stay as built).
            # A month is reported only if every one of its hours lies in a computed week.
            per_month, covered = defaultdict(float), defaultdict(int)
            for w, v in inflow.items():
                n = int((h._next_week(w, tz).replace(tzinfo=None) - w).total_seconds() // 3600)
                for k in range(n):
                    t = w + timedelta(hours=k)
                    per_month[(t.year, t.month)] += v / n
                    covered[(t.year, t.month)] += 1
            for (y, m), v in sorted(per_month.items()):
                nxt = datetime(y + (m == 12), m % 12 + 1, 1)
                need = int((nxt - datetime(y, m, 1)).total_seconds() // 3600)
                if covered[(y, m)] == need:
                    monthly_rows.append({"zone": zone, "reading": reading, "year": y, "month": m,
                                         "implied_inflow_mwh": round(v, 1)})
        zones_report[zone] = rep
    for name, rows in (("inflow_weekly.csv", weekly_rows), ("inflow_monthly.csv", monthly_rows)):
        with open(out / name, "w", newline="", encoding="utf-8") as f:
            wr = csv.DictWriter(f, fieldnames=list(rows[0]))
            wr.writeheader()
            wr.writerows(rows)
    report = {"code_version": h.CODE_VERSION, "storage_from": str((out / "targets.csv").relative_to(REPO)),
              "raw_dirs": [str(d.relative_to(REPO)) for d in dirs],
              "files": {f"{k[0]}:{k[1]}": {"file": str(p.relative_to(REPO)), "sha256": m.get("sha256")}
                        for k, (p, m) in sorted(chosen.items())},
              "failed_requests": failed, "parse_problems": problems, "zones": zones_report,
              "note": "implied inflow = delta stored energy + reservoir generation - pumping; spill unpublished, "
                      "so a lower bound; both readings of the weekly value are reported"}
    (out / "inflow_report.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    for zone, r in zones_report.items():
        print(f"{zone}: used={r['used']} " + (f"negative weeks end/start={r['negative_weeks_end']}/{r['negative_weeks_start']} "
              f"incomplete gen weeks={len(r['weeks_with_incomplete_generation'])}" if r["used"] else r["reason"]))
    print(f"failed requests: {[(x['label'], x['year']) for x in failed]}; parse problems: {len(problems)}")
    print(f"wrote {out / 'inflow_weekly.csv'} ({len(weekly_rows)} rows), inflow_monthly.csv, inflow_report.json")
    return 1 if problems else 0


def build_inflow_shape(args) -> int:
    """Monthly inflow factors for PyPSA-Eur patch 0008 from the model-vs-observed comparison
    (scripts/lt_hydro_inflow_compare.py): zones that pass config inflow_shape get factors; the rest
    are listed with the reason and keep upstream inflow."""
    import csv
    from collections import defaultdict

    cfg = load_config()
    sc = cfg["inflow_shape"]
    builds = sorted(d for d in OUT_ROOT.glob("entsoe-hydro-reservoirs-*")
                    if (d / f"inflow_compare_{args.year}_{sc['reading']}.csv").exists())
    if not builds:
        print(f"no inflow_compare_{args.year}_{sc['reading']}.csv; run make lt-hydro-inflow-build first")
        return 1
    out = builds[-1]
    src = out / f"inflow_compare_{args.year}_{sc['reading']}.csv"
    model, observed = defaultdict(dict), defaultdict(dict)
    with open(src, encoding="utf-8") as f:
        for r in csv.DictReader(f):
            m = int(r["month"])
            model[r["zone"]][m] = float(r["model_mwh"])
            if r["observed_mwh"] not in ("", "nan", "NaN"):
                observed[r["zone"]][m] = float(r["observed_mwh"])
    rows, report = [], {}
    for zone in sorted(model):
        factors, why = h.shape_factors(model[zone], observed.get(zone, {}), sc["max_annual_rel_diff"])
        report[zone] = {"reshaped": factors is not None, "reason": why,
                        "model_twh": round(sum(model[zone].values()) / 1e6, 3),
                        "observed_twh": round(sum(observed.get(zone, {}).values()) / 1e6, 3)}
        for m, fac in sorted((factors or {}).items()):
            rows.append({"zone": zone, "year": args.year, "month": m, "factor": round(fac, 6)})
    if not rows:
        print("no zone passed the inflow_shape checks; nothing written")
        return 1
    path = out / f"inflow_shape_{args.year}.csv"
    with open(path, "w", newline="", encoding="utf-8") as f:
        wr = csv.DictWriter(f, fieldnames=list(rows[0]))
        wr.writeheader()
        wr.writerows(rows)
    (out / f"inflow_shape_{args.year}_report.json").write_text(json.dumps(
        {"code_version": h.CODE_VERSION, "source": str(src.relative_to(REPO)), "config": sc, "zones": report},
        indent=2, sort_keys=True) + "\n", encoding="utf-8")
    for zone, r in report.items():
        print(f"{zone}: reshaped={r['reshaped']} model={r['model_twh']} TWh observed={r['observed_twh']} TWh"
              + (f"  ({r['reason']})" if r["reason"] else ""))
    print(f"wrote {path} ({len(rows)} rows)")
    return 0


def _observed_year_mwh(cfg: dict, section: str, zones: list[str], year: int) -> tuple[dict, dict]:
    """Observed annual generation (MWh) per zone for one psrType section and year, from the newest
    successful response: None if the zone answered no data; refused (in problems) unless every hour of
    the year is published and complete."""
    import calendar
    psr = cfg[section]["psr_type"]
    reqs = [r for r in generation_requests(cfg, section) if r[0] in zones and r[2] == year]
    _, chosen, failed = latest_responses(cfg, GEN_SECTIONS[section], reqs, f"A75_A16_{psr}")
    from atlas_pipelines.core.hashing import sha256_bytes
    out, problems = {}, {f"{x['label']}:{psr}": x["reason"] for x in failed}
    hours = 8784 if calendar.isleap(year) else 8760
    for (zone, _), (path, meta) in chosen.items():
        raw = path.read_bytes()
        if sha256_bytes(raw) != meta.get("sha256"):
            problems[f"{zone}:{psr}"] = "SHA-256 mismatch"
            continue
        r = h.parse_generation(raw, cfg["zones"][zone]["eic"], psr)
        if r.no_data:
            out[zone] = None
        elif r.problem:
            problems[f"{zone}:{psr}"] = r.problem
        elif len(r.generation) != hours:
            problems[f"{zone}:{psr}"] = f"{len(r.generation)} of {hours} hours complete"
        else:
            out[zone] = sum(r.generation.values())
    return out, problems


def build_inflow_rebalance(args) -> int:
    """Rebalanced and reshaped reservoir inflow factors for patch 0008 (config inflow_shape.rebalance)."""
    import csv
    from collections import defaultdict

    cfg = load_config()
    sc = cfg["inflow_shape"]
    y = args.year
    builds = sorted(d for d in OUT_ROOT.glob("entsoe-hydro-reservoirs-*") if (d / f"model_hydro_monthly_{y}.csv").exists())
    if not builds:
        print(f"no model_hydro_monthly_{y}.csv; run make lt-hydro-inflow-build first")
        return 1
    out = builds[-1]
    res_m, ror_m, obs_m = defaultdict(dict), defaultdict(dict), defaultdict(dict)
    with open(out / f"model_hydro_monthly_{y}.csv", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            res_m[r["zone"]][int(r["month"])] = float(r["reservoir_inflow_mwh"])
            ror_m[r["zone"]][int(r["month"])] = float(r["ror_potential_mwh"])
    with open(out / "inflow_monthly.csv", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            if r["reading"] == sc["reading"] and int(r["year"]) == y:
                obs_m[r["zone"]][int(r["month"])] = float(r["implied_inflow_mwh"])
    report, rows, problems = {"countries": {}, "zones": {}}, [], {}
    new_total, extra = {}, {}
    for country, zones in sc["rebalance"]["countries"].items():
        b12, p12 = _observed_year_mwh(cfg, "generation", zones, y)
        b11, p11 = _observed_year_mwh(cfg, "run_of_river", zones, y)
        bad = {**p12, **p11}
        missing = [z for z in zones if z not in b12 or z not in b11]
        if bad or missing:
            problems[country] = {"problems": bad, "missing": missing}
            continue
        observed = {z: (b12[z] or 0.0) + (b11[z] or 0.0) for z in zones}
        ror = {z: sum(ror_m[z].values()) for z in zones}
        available = {z: sum(res_m[z].values()) + ror[z] for z in zones}
        new = h.rebalance(available, ror, observed)
        new_total.update(new)
        # Where the zone publishes no B11, its B12 (and so the implied inflow) covers run-of-river too.
        extra.update({z: ror[z] if b11[z] is None else 0.0 for z in zones})
        report["countries"][country] = {
            "model_available_twh": round(sum(available.values()) / 1e6, 3),
            "observed_b11_b12_twh": round(sum(observed.values()) / 1e6, 3),
            "zones": {z: {"observed_twh": round(observed[z] / 1e6, 3), "b11_published": b11[z] is not None,
                          "model_available_twh": round(available[z] / 1e6, 3), "ror_twh": round(ror[z] / 1e6, 3),
                          "reservoir_inflow_twh": [round(sum(res_m[z].values()) / 1e6, 3), round(new[z] / 1e6, 3)]}
                      for z in zones}}
    if problems:
        print(f"refusing: observed generation incomplete or unparsed: {problems}")
        return 1
    for zone in sorted(res_m):
        if not sum(res_m[zone].values()) > 0:
            continue
        target = new_total.get(zone)
        factors, why = h.shape_factors(res_m[zone], obs_m.get(zone, {}), sc["max_annual_rel_diff"],
                                       new_total=target, compare_extra=extra.get(zone, 0.0))
        how = "shape" if factors else None
        if factors is None and target is not None:
            factors, how = {m: target / sum(res_m[zone].values()) for m in res_m[zone]}, "total only"
        report["zones"][zone] = {"applied": how, "shape_refused": why,
                                 "reservoir_inflow_twh": round(sum(res_m[zone].values()) / 1e6, 3),
                                 "new_twh": round((target or sum(res_m[zone].values())) / 1e6, 3)}
        for m, fac in sorted((factors or {}).items()):
            rows.append({"zone": zone, "year": y, "month": m, "factor": round(fac, 6)})
    path = out / f"inflow_shape_{y}_rebalanced.csv"
    with open(path, "w", newline="", encoding="utf-8") as f:
        wr = csv.DictWriter(f, fieldnames=["zone", "year", "month", "factor"])
        wr.writeheader()
        wr.writerows(rows)
    report.update(code_version=h.CODE_VERSION, config=sc)
    (out / f"inflow_shape_{y}_rebalanced_report.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    for zone, r in report["zones"].items():
        print(f"{zone}: {r['applied'] or 'upstream'}  reservoir inflow {r['reservoir_inflow_twh']} -> {r['new_twh']} TWh"
              + (f"  (shape refused: {r['shape_refused']})" if r["shape_refused"] and r["applied"] else ""))
    print(f"wrote {path} ({len(rows)} rows)")
    return 0


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    f = sub.add_parser("fetch")
    f.add_argument("--dry-run", action="store_true", help="list the requests without network")
    f.add_argument("--only", help="comma-separated label:year requests to (re)fetch, e.g. SE02AC:2016")
    g = sub.add_parser("fetch-generation")
    g.add_argument("--dry-run", action="store_true", help="list the requests without network")
    g.add_argument("--only", help="comma-separated label:year requests to (re)fetch, e.g. SE03AC:2023")
    g.add_argument("--ror", action="store_true", help="run-of-river (config run_of_river, B11) instead of B12")
    sub.add_parser("build")
    sub.add_parser("build-inflow")
    s = sub.add_parser("build-inflow-shape")
    s.add_argument("--year", type=int, required=True)
    rb = sub.add_parser("build-inflow-rebalance")
    rb.add_argument("--year", type=int, required=True)
    args = p.parse_args()
    return {"fetch": fetch, "fetch-generation": fetch_generation, "build": build,
            "build-inflow": build_inflow, "build-inflow-shape": build_inflow_shape,
            "build-inflow-rebalance": build_inflow_rebalance}[args.cmd](args)


if __name__ == "__main__":
    sys.exit(main())
