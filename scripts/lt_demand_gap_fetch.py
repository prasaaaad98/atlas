"""Supplement PyPSA-Eur's 2023 demand archive where it is missing, from ENTSO-E (never filled).

Why: the full-year 2023 run fails on 15 missing demand hours (docs/architecture/lt-e2-full-year-inputs.md);
ADR-E07 forbids interpolation. Run with the pipelines venv from the repo root.

  fetch  OWNER-RUN, network, ENTSOE_TOKEN (env or .env; never printed): finds the gaps offline from the
         local archive, then requests ENTSO-E 6.1.A Actual Total Load for each (country, UTC day) with
         gaps (13 requests for 2023) through the entsoe limit key. Saves every response unchanged with a
         .meta.json (redacted URL, status, outcome class, SHA-256) into a new
         local_only/lt/raw/entsoe-demand-gaps-<utc stamp>/ directory; never overwrites.
  build  offline: verifies each saved file against its SHA-256, runs the overlap (definition) check per
         country-day, writes the supplement (only gap hours that pass) and a report into
         local_only/lt/demand-supplement/<raw dir name>/. Unresolved hours are listed, not filled.

  operator-fetch  OWNER-RUN, network, no key: for hours ENTSO-E itself lacks, requests the grid operators'
         open data (RTE eco2mix for FR, Energinet for DK; config/lt/demand_gaps.yaml operator_sources) into
         local_only/lt/raw/operator-demand-gaps-<utc stamp>/ with receipts.
  operator-build  offline: same overlap check per candidate in the configured order; writes
         supplement-final.csv (ENTSO-E + operator hours) and report-final.json next to the ENTSO-E build.
  estimate  offline, OWNER EXCEPTION (2026-12-03, option b): linear interpolation, flagged `estimated`,
         for remaining runs of <= estimate.max_run_hours; writes supplement-complete.csv and
         masked_hours.json (validation must exclude those hours).

Every subcommand takes --year (default: the config year). Directories carry the year
(`<kind>-y<year>-<stamp>`) and each step reads only its own year's latest directory; unprefixed
directories from before this option belong to the config year (2023).

Data stays local (ENTSO-E data is not redistributed; local_only is gitignored).
"""
import argparse
import csv
import json
import os
import sys
from datetime import date, datetime, timezone
from pathlib import Path

import time

import yaml

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "pipelines"))
from atlas_pipelines.lt import demand_gaps as g  # noqa: E402

RAW_ROOT = REPO / "local_only/lt/raw"
OUT_ROOT = REPO / "local_only/lt/demand-supplement"


def load_inputs(year: int | None = None):
    cfg = yaml.safe_load((REPO / "config/lt/demand_gaps.yaml").read_text())
    if cfg.get("version") != 1:
        raise ValueError("config/lt/demand_gaps.yaml: unsupported version")
    if year is not None and year != cfg["year"]:
        # Other hindcast years (ADR-E09: 2024, 2025) list their gaps against the same archives and
        # the same model countries, read from that year's full-year run config.
        cfg = {**cfg, "year": year, "pypsa_config": f"config/lt/pypsa/atlas-hist-year-{year}.yaml"}
    countries = yaml.safe_load((REPO / cfg["pypsa_config"]).read_text())["countries"]
    missing_eic = sorted(set(countries) - set(cfg["eic"]))
    if missing_eic:
        raise ValueError(f"no EIC configured for {missing_eic}")
    archives = [g.read_archive(str(REPO / cfg["archive"][k]), countries, cfg["year"]) for k in ("entsoe", "opsd", "neso")]
    load = g.combined_load(archives, countries, cfg["year"])
    return cfg, countries, load, g.find_gaps(load, countries)


def cfg_year() -> int:
    return yaml.safe_load((REPO / "config/lt/demand_gaps.yaml").read_text())["year"]


def stem(country: str, day: date) -> str:
    return f"{country}_{day.isoformat()}_A65_A16"


def fetch(args) -> int:
    from atlas_pipelines.cli import _load_dotenv
    from atlas_pipelines.core.hashing import sha256_bytes
    from atlas_pipelines.core.http import RateLimiter, http_get
    from atlas_pipelines.core.limits import load_limit
    from atlas_pipelines.core.markets import iso_utc
    from atlas_pipelines.sources.entsoe import day_ahead as da

    cfg, _, _, gaps = load_inputs(args.year)
    reqs = g.requests_for(gaps)
    print(f"{cfg['year']}: {len(gaps)} missing hours -> {len(reqs)} requests")
    by_country = {}
    for c, _h in gaps:
        by_country[c] = by_country.get(c, 0) + 1
    print("  missing hours by country:", dict(sorted(by_country.items())))
    if args.dry_run:
        for c, d in reqs:
            print(f"  {c} {d}  {g.request_params(cfg['eic'][c], d)}")
        return 0
    _load_dotenv(REPO / ".env", ("ENTSOE_TOKEN",))
    token = os.environ.get("ENTSOE_TOKEN")
    if not token:
        print("ENTSOE_TOKEN is not set (environment or .env)")
        return 2
    out = RAW_ROOT / g.dir_name("entsoe-demand-gaps", cfg["year"], stamp())
    out.mkdir(parents=True, exist_ok=False)
    limiter = RateLimiter(load_limit("entsoe", REPO / "config" / "limits").rpm)
    failures = 0
    for c, d in reqs:
        res = http_get(da.BASE_URL, {**g.request_params(cfg["eic"][c], d), "securityToken": token},
                       limiter=limiter, secret_params=("securityToken",))
        print(f"{c} {d}: {res.status} {res.outcome} {res.error_class or ''}")
        meta = {"source": "entsoe", "country": c, "eic": cfg["eic"][c], "utc_day": d.isoformat(),
                "item": "6.1.A Actual Total Load (A65/A16)", "url": res.url_redacted, "http_status": res.status,
                "outcome": res.outcome, "error_class": res.error_class, "detail": res.detail,
                "fetched_at": iso_utc(datetime.now(timezone.utc)), "code_version": g.CODE_VERSION}
        if res.outcome != "unknown":
            (out / f"{stem(c, d)}.xml").write_bytes(res.body)
            meta.update(sha256=sha256_bytes(res.body), bytes=len(res.body))
        (out / f"{stem(c, d)}.meta.json").write_text(json.dumps(meta, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        failures += res.outcome != "succeeded"
    print(f"saved to {out}  (failed or unknown: {failures}); next: python scripts/lt_demand_gap_fetch.py build --year {cfg['year']}")
    return 0 if failures == 0 else 1


def build(args) -> int:
    from atlas_pipelines.core.hashing import sha256_bytes

    cfg, countries, load, gaps = load_inputs(args.year)
    raw = args.raw_dir or g.latest_dir(RAW_ROOT, "entsoe-demand-gaps", cfg["year"], cfg_year())
    if raw is None:
        print(f"no {cfg['year']} entsoe-demand-gaps directory under local_only/lt/raw; run fetch first")
        return 2
    docs, integrity = {}, []
    for c, d in g.requests_for(gaps):
        body, meta_path = raw / f"{stem(c, d)}.xml", raw / f"{stem(c, d)}.meta.json"
        if not meta_path.exists() or not body.exists():
            continue
        meta = json.loads(meta_path.read_text())
        if meta.get("utc_day") != d.isoformat():   # a --raw-dir of another year or request set
            raise ValueError(f"{meta_path.name}: utc_day {meta.get('utc_day')} is not the requested {d}")
        data = body.read_bytes()
        if meta.get("sha256") != sha256_bytes(data) or meta.get("outcome") != "succeeded":
            integrity.append({"country": c, "utc_day": d.isoformat(), "reason": "hash mismatch or not succeeded"})
            continue
        docs[(c, d)] = {"raw": data, "sha256": meta["sha256"], "file": body.relative_to(REPO).as_posix()}
    rows, unresolved, checks = g.build_supplement(gaps, docs, load, cfg)
    out = OUT_ROOT / raw.name
    out.mkdir(parents=True, exist_ok=True)
    with (out / "supplement.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["utc", "country", "load_mw", "source_file", "source_sha256", "method"])
        w.writeheader()
        for r in rows:
            w.writerow({**r, "utc": r["utc"].strftime("%Y-%m-%d %H:%M:%S"), "load_mw": repr(r["load_mw"])})
    report = {"code_version": g.CODE_VERSION, "year": cfg["year"], "raw_dir": raw.relative_to(REPO).as_posix(),
              "gap_hours": len(gaps), "supplied": len(rows), "unresolved": unresolved,
              "integrity_failures": integrity, "requests": checks,
              "tolerance_rel": cfg["tolerance_rel"], "min_overlap_hours": cfg["min_overlap_hours"],
              "eic_source": cfg["eic_source"]}
    (out / "report.json").write_text(json.dumps(report, indent=2, sort_keys=True, default=str) + "\n", encoding="utf-8")
    for r in checks:
        ov = r.get("overlap") or {}
        print(f"{r['country']} {r['utc_day']}: {r['result']}  compared={ov.get('hours_compared')} "
              f"max_rel_diff={ov.get('max_rel_diff')}")
    print(f"supplied {len(rows)} of {len(gaps)} missing hours; unresolved {len(unresolved)}; written to {out}")
    return 0 if not unresolved and not integrity else 1


def latest_entsoe_build(year: int):
    """(supplement dir, report) of `year`'s latest ENTSO-E build; operator steps continue from it."""
    out = g.latest_dir(OUT_ROOT, "entsoe-demand-gaps", year, cfg_year())
    if out is None or not (out / "report.json").exists():
        raise ValueError(f"no {year} ENTSO-E build report; run fetch and build first")
    report = json.loads((out / "report.json").read_text())
    if report.get("year") != year:   # invariant: operator/estimate steps never cross years
        raise ValueError(f"{out.name}: report year {report.get('year')} is not {year}")
    return out, report


def stamp() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def operator_requests(cfg, report):
    from atlas_pipelines.lt import demand_operator as op

    days = sorted({(u["country"], datetime.fromisoformat(u["utc"]).date()) for u in report["unresolved"]})
    reqs = []
    for c, d in days:
        for cand in cfg.get("operator_sources", {}).get(c, []):
            if cand["id"] not in op.SOURCES:
                raise ValueError(f"unknown operator source {cand['id']!r}")
            reqs.append((cand["id"], c, d))
    return reqs


def operator_fetch(args) -> int:
    from atlas_pipelines.core.hashing import sha256_bytes
    from atlas_pipelines.core.http import RateLimiter, http_get
    from atlas_pipelines.core.markets import iso_utc
    from atlas_pipelines.lt import demand_operator as op

    cfg = yaml.safe_load((REPO / "config/lt/demand_gaps.yaml").read_text())
    year = args.year or cfg["year"]
    _, report = latest_entsoe_build(year)
    reqs = operator_requests(cfg, report)
    print(f"{len(report['unresolved'])} hours unresolved at ENTSO-E -> {len(reqs)} operator requests")
    if args.dry_run:
        for src, c, d in reqs:
            url, params = op.request(src, d)
            print(f"  {src} {c} {d}  {url} {params}")
        return 0
    out = RAW_ROOT / g.dir_name("operator-demand-gaps", year, stamp())
    out.mkdir(parents=True, exist_ok=False)
    limiter = RateLimiter(rpm=6)   # a handful of one-off requests
    failures = 0
    for src, c, d in reqs:
        url, params = op.request(src, d)
        # Energinet answered 429 "try again in 295 seconds" after two quick requests (2026-12-04):
        # wait the server's time and retry the same request (at most 3 tries), never skip ahead.
        res = op.get_with_backoff(lambda: http_get(url, params, limiter=limiter),
                                  lambda s: (print(f"  rate limited; waiting {s:.0f} s"), time.sleep(s)),
                                  max_tries=3, default_wait_s=300)
        print(f"{src} {c} {d}: {res.status} {res.outcome} {res.error_class or ''}")
        name = f"{src}_{c}_{d.isoformat()}"
        meta = {"source": src, "country": c, "utc_day": d.isoformat(), "url": res.url_redacted,
                "http_status": res.status, "outcome": res.outcome, "error_class": res.error_class,
                "detail": res.detail, "fetched_at": iso_utc(datetime.now(timezone.utc)), "code_version": op.CODE_VERSION}
        if res.outcome != "unknown":
            (out / f"{name}.json").write_bytes(res.body)
            meta.update(sha256=sha256_bytes(res.body), bytes=len(res.body))
        (out / f"{name}.meta.json").write_text(json.dumps(meta, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        failures += res.outcome != "succeeded"
    print(f"saved to {out}  (failed or unknown: {failures}); next: make lt-demand-gaps-operator-build")
    return 0 if failures == 0 else 1


def operator_build(args) -> int:
    from datetime import timedelta

    from atlas_pipelines.core.hashing import sha256_bytes
    from atlas_pipelines.lt import demand_operator as op

    cfg, _, load, _ = load_inputs(args.year)
    entsoe_dir, report = latest_entsoe_build(cfg["year"])
    raw = args.raw_dir or g.latest_dir(RAW_ROOT, "operator-demand-gaps", cfg["year"], cfg_year())
    if raw is None:
        print(f"no {cfg['year']} operator-demand-gaps directory under local_only/lt/raw; run operator-fetch first")
        return 2
    docs, integrity = {}, []
    for src, c, d in operator_requests(cfg, report):
        body, meta_path = raw / f"{src}_{c}_{d.isoformat()}.json", raw / f"{src}_{c}_{d.isoformat()}.meta.json"
        if not body.exists() or not meta_path.exists():
            continue
        meta, data = json.loads(meta_path.read_text()), body.read_bytes()
        if meta.get("utc_day") != d.isoformat():
            raise ValueError(f"{meta_path.name}: utc_day {meta.get('utc_day')} is not the requested {d}")
        if meta.get("sha256") != sha256_bytes(data) or meta.get("outcome") != "succeeded":
            integrity.append({"source": src, "country": c, "utc_day": d.isoformat(), "reason": "hash mismatch or not succeeded"})
            continue
        docs[(src, c, d)] = {"raw": data, "sha256": meta["sha256"], "file": body.relative_to(REPO).as_posix()}
    archive_days = {}
    for u in report["unresolved"]:
        c, d = u["country"], datetime.fromisoformat(u["utc"]).date()
        start = datetime(d.year, d.month, d.day)
        rows_ = load.filter((load["utc"] >= start) & (load["utc"] < start + timedelta(days=1)))
        archive_days[(c, d)] = dict(zip(rows_["utc"].to_list(), rows_[c].to_list()))
    rows, still, checks = op.resolve(report["unresolved"], docs, archive_days, cfg)
    with (entsoe_dir / "supplement.csv").open(newline="", encoding="utf-8") as f:
        entsoe_rows = list(csv.DictReader(f))
    fields = ["utc", "country", "load_mw", "source_file", "source_sha256", "method"]
    with (entsoe_dir / "supplement-final.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        w.writerows(entsoe_rows)
        for r in rows:
            w.writerow({**r, "utc": r["utc"].strftime("%Y-%m-%d %H:%M:%S"), "load_mw": repr(r["load_mw"])})
    final = {"code_version": op.CODE_VERSION, "entsoe_report": (entsoe_dir / "report.json").relative_to(REPO).as_posix(),
             "operator_raw_dir": raw.relative_to(REPO).as_posix(), "gap_hours": report["gap_hours"],
             "supplied_entsoe": len(entsoe_rows), "supplied_operator": len(rows),
             "unresolved": still, "integrity_failures": integrity, "candidates": checks}
    (entsoe_dir / "report-final.json").write_text(json.dumps(final, indent=2, sort_keys=True, default=str) + "\n", encoding="utf-8")
    for r in checks:
        ov = r.get("overlap") or {}
        print(f"{r['source']} {r['country']} {r['utc_day']}: {r['result']}  compared={ov.get('hours_compared')} "
              f"max_rel_diff={ov.get('max_rel_diff')}  absent={r.get('gap_hours_absent_in_source')}")
    print(f"ENTSO-E {len(entsoe_rows)} + operators {len(rows)} of {report['gap_hours']} missing hours; "
          f"unresolved {len(still)}; written to {entsoe_dir / 'supplement-final.csv'}")
    return 0 if not still and not integrity else 1


def estimate(args) -> int:
    """OWNER EXCEPTION (option b): flagged linear interpolation for what is still missing."""
    from collections import defaultdict

    cfg, _, load, gaps = load_inputs(args.year)
    est_cfg = cfg.get("estimate") or {}
    if est_cfg.get("method") != "linear" or not isinstance(est_cfg.get("max_run_hours"), int):
        raise ValueError("config/lt/demand_gaps.yaml estimate: needs method linear and an integer max_run_hours")
    entsoe_dir, _ = latest_entsoe_build(cfg["year"])
    final_path = entsoe_dir / "report-final.json"
    if not final_path.exists():
        raise ValueError("no report-final.json; run operator-build first")
    final = json.loads(final_path.read_text())
    with (entsoe_dir / "supplement-final.csv").open(newline="", encoding="utf-8") as f:
        observed = list(csv.DictReader(f))
    gap_set = {(c, t) for c, t in gaps}
    for r in observed:   # the observed supplement may only cover archive gaps
        if (r["country"], datetime.fromisoformat(r["utc"])) not in gap_set:
            raise ValueError(f"supplement row {r['country']} {r['utc']} is not an archive gap")
    by_country = defaultdict(list)
    for u in final["unresolved"]:
        by_country[u["country"]].append(datetime.fromisoformat(u["utc"]))
    rows, still = [], []
    for c, hours in sorted(by_country.items()):
        series = dict(zip(load["utc"].to_list(), load[c].to_list()))
        for r in observed:
            if r["country"] == c:
                series[datetime.fromisoformat(r["utc"])] = float(r["load_mw"])
        est, unresolved = g.interpolate_short_runs(series, hours, est_cfg["max_run_hours"])
        for h, v in sorted(est.items()):
            rows.append({"utc": h.strftime("%Y-%m-%d %H:%M:%S"), "country": c, "load_mw": repr(v), "source_file": "",
                         "source_sha256": "", "method": f"ESTIMATED linear interpolation between observed neighbours "
                                                        f"(owner exception 2026-12-03, max run {est_cfg['max_run_hours']} h)",
                         "kind": "estimated"})
        still += [{**u, "country": c} for u in unresolved]
    fields = ["utc", "country", "load_mw", "source_file", "source_sha256", "method", "kind"]
    with (entsoe_dir / "supplement-complete.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        w.writerows({**r, "kind": "observed"} for r in observed)
        w.writerows(rows)
    masked = {"reason": "demand input estimated (owner exception 2026-12-03); exclude from every validation metric",
              "hours_utc": [{"country": r["country"], "utc": r["utc"]} for r in rows]}
    (entsoe_dir / "masked_hours.json").write_text(json.dumps(masked, indent=2) + "\n", encoding="utf-8")
    for r in rows:
        print(f"ESTIMATED {r['country']} {r['utc']} {float(r['load_mw']):.1f} MW")
    print(f"observed {len(observed)} + estimated {len(rows)} of {len(gaps)} missing hours; unresolved {len(still)}; "
          f"written to {entsoe_dir / 'supplement-complete.csv'}")
    for u in still:
        print(f"UNRESOLVED {u['country']} {u['utc']}: {u['reason']}")
    return 0 if not still and len(observed) + len(rows) == len(gaps) else 1


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    f = sub.add_parser("fetch", help="OWNER-RUN: request ENTSO-E load for days with gaps")
    f.add_argument("--dry-run", action="store_true", help="list the requests without network")
    b = sub.add_parser("build", help="offline: overlap check and supplement file")
    b.add_argument("--raw-dir", type=Path)
    of = sub.add_parser("operator-fetch", help="OWNER-RUN: RTE/Energinet data for hours ENTSO-E lacks")
    of.add_argument("--dry-run", action="store_true", help="list the requests without network")
    ob = sub.add_parser("operator-build", help="offline: overlap check, final supplement")
    ob.add_argument("--raw-dir", type=Path)
    e = sub.add_parser("estimate", help="offline, OWNER EXCEPTION: flagged linear interpolation for runs <= 2 h")
    for sp in (f, b, of, ob, e):
        sp.add_argument("--year", type=int, help="hindcast year (default: config/lt/demand_gaps.yaml year)")
    args = p.parse_args()
    commands = {"fetch": fetch, "build": build, "operator-fetch": operator_fetch, "operator-build": operator_build, "estimate": estimate}
    try:
        return commands[args.cmd](args)
    except (ValueError, OSError, KeyError) as exc:
        print(f"demand gap {args.cmd} failed: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
