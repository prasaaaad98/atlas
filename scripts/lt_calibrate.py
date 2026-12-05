"""Fit and score LT price-shape calibration candidates (E3) on hindcast runs, offline.

Why: ADR-E04/E09: fit on 2023, select on 2024 by battery-revenue error, test 2025 once. This script
does the fit and the scoring with the same simulator and index check as the benchmark's evaluate
task (compare.daily_rows + compare.hindcast_eval), on calibrated instead of raw model prices.
Run with the pipelines venv from the repo root (offline; reads the local lake only):

  python scripts/lt_calibrate.py fit   --run atlas-hist-year-2023 [--zone DE_LU]
  python scripts/lt_calibrate.py score --run atlas-hist-year-2023 --year 2023 --in-sample [--methods ...]
  python scripts/lt_calibrate.py level --config config/lt/calibration-lt-cal-3.yaml --fit-run atlas-hist-year-2023-vre

fit   writes local_only/lt/calibration/<calibration_version>/<run>/<zone>/<method>.json per candidate.
level compares daily mean prices on the config's level_check window (lt-cal-3; any observed
      resolution) and writes level_<first>_<last>.json.
score applies them to <run>'s model prices for --year and writes score_<year>_<label>.json + prints
      the revenue table. A fit year must be scored with --in-sample (refused otherwise, and vice versa).
Outputs stay local: artefacts are statistics of ENTSO-E prices (not redistributed).
The lake's current pointers live in Postgres; while it is down a partition with several attempts is
used only if all attempts are byte-identical (otherwise refused: start the control plane).
"""
import argparse
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo
from pathlib import Path

import polars as pl
import yaml

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "pipelines"))
from atlas_pipelines.core.hashing import sha256_file  # noqa: E402
from atlas_pipelines.core.manifest import read_pointer  # noqa: E402
from atlas_pipelines.defs.lt_benchmark import TZ, compare_hours, load_runs  # noqa: E402
from atlas_pipelines.defs.sim_entsoe import representative_specs  # noqa: E402
from atlas_pipelines.lt import calibrate as cal  # noqa: E402
from atlas_pipelines.lt import compare  # noqa: E402

LAKE = REPO / "lake"
OUT = REPO / "local_only/lt/calibration"


def one_file(layer: str, asset: str, key: str) -> Path:
    p = read_pointer(str(LAKE), f"{layer}.{asset}", key)
    if p is not None:
        path = LAKE / p["uri"]
        if sha256_file(path) != p["content_hash"]:
            raise ValueError(f"{asset} {key}: hash mismatch with its pointer")
        return path
    files = sorted((LAKE / layer / asset / f"date={key}").glob("attempt=*/part-0.parquet"))
    if not files:
        raise ValueError(f"{layer}.{asset} {key}: no partition (never filled)")
    if len({sha256_file(f) for f in files}) == 1:
        return files[0]
    cur = atlas_current(f"{layer}.{asset}", key)
    if cur is None:
        raise ValueError(f"{layer}.{asset} {key}: {len(files)} differing attempts; current pointer is in "
                         "Postgres (start the control plane and set ATLAS_URL)")
    path = LAKE / cur["uri"]
    if sha256_file(path) != cur["content_hash"]:
        raise ValueError(f"{asset} {key}: hash mismatch with Atlas's current pointer")
    return path


def atlas_current(asset_key: str, key: str) -> dict | None:
    """Atlas's current pointer for a partition (read-only GET, the same endpoint workers resolve inputs
    with), or None when ATLAS_URL is unset or the partition has no current output."""
    base = os.environ.get("ATLAS_URL")
    if not base:
        return None
    url = f"{base.rstrip('/')}/assets/{urllib.parse.quote(asset_key)}/partitions/{urllib.parse.quote(key)}"
    try:
        with urllib.request.urlopen(url, timeout=10) as r:
            out = json.loads(r.read())
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return None
        raise ValueError(f"{asset_key} {key}: Atlas HTTP {e.code}") from None
    except OSError as e:
        raise ValueError(f"{asset_key} {key}: Atlas unreachable ({e})") from None
    return (out or {}).get("current")


def days_of(year: int):
    d = date(year, 1, 1)
    while d.year == year:
        yield d
        d += timedelta(days=1)


def joined_for(run: dict, slug: str, zone: str, masked: bool = True) -> pl.DataFrame:
    """Hourly model vs observed for the run's window; masked hours removed unless masked=False
    (calibration must see complete days; the mask is then applied before any metric)."""
    first = datetime.fromisoformat(run["first_utc"].replace("Z", "+00:00"))
    model = pl.read_parquet(one_file("silver", f"lt_model_prices__{slug}", first.date().isoformat()))
    hours = compare_hours(run)              # 2025: hourly days only (ADR-E10 option a)
    last = first + timedelta(hours=hours - 1)
    obs_days, d = [], first.date() - timedelta(days=1)          # local days straddle UTC midnight
    while d <= last.date() + timedelta(days=1):
        try:
            obs_days.append(pl.read_parquet(one_file("silver", f"power_prices__entsoe_{zone.lower()}", d.isoformat())))
        except ValueError:
            if first.date() <= d <= last.date():
                raise
        d += timedelta(days=1)
    observed = pl.concat(obs_days, how="diagonal_relaxed")
    joined, checks = compare.join_zone(model, observed, zone, run["zones"][zone]["bus"], first, hours)
    failed = [c for c in checks if not c.passed]
    if failed:
        raise ValueError(f"join failed: {[(c.check_name, c.metrics) for c in failed]}")
    if masked:
        joined, _ = compare.apply_mask(joined, mask_of(run))
    return joined


def with_state(joined: pl.DataFrame, run: dict, slug: str, zone: str) -> pl.DataFrame:
    """Join the zone bus's model system state (silver.lt_model_state, lt-export-2) onto the compared
    hours. Every compared hour must have a state row (never filled)."""
    first = datetime.fromisoformat(run["first_utc"].replace("Z", "+00:00"))
    state = pl.read_parquet(one_file("silver", f"lt_model_state__{slug}", first.date().isoformat()))
    state = state.filter(pl.col("bus") == run["zones"][zone]["bus"]).select("interval_start_utc", *cal.STATE_INPUTS)
    out = joined.join(state, on="interval_start_utc", how="left")
    missing = out.filter(pl.col("load_mw").is_null()).height
    if missing:
        raise ValueError(f"{missing} compared hours have no model state row (re-run the lt-export-2 export)")
    return out


def model_frame(run: dict, slug: str, zone: str, state: bool) -> pl.DataFrame:
    """The zone bus's model prices (and system state) for the run's FULL window, without observed
    prices. Calibration is applied here, because daily methods need complete UTC days, even where the
    comparison stops early (compare_last_utc). Every run hour must be present once (never filled)."""
    first = datetime.fromisoformat(run["first_utc"].replace("Z", "+00:00"))
    bus = run["zones"][zone]["bus"]
    m = (pl.read_parquet(one_file("silver", f"lt_model_prices__{slug}", first.date().isoformat()))
         .filter(pl.col("bus") == bus).select("interval_start_utc", pl.col("price").alias("model"))
         .sort("interval_start_utc"))
    expected = [first + timedelta(hours=i) for i in range(run["hours"])]
    if m["interval_start_utc"].to_list() != expected:
        raise ValueError(f"model prices at {bus}: {m.height} rows, expected the run's {run['hours']} hours once")
    if state:
        st = pl.read_parquet(one_file("silver", f"lt_model_state__{slug}", first.date().isoformat()))
        st = st.filter(pl.col("bus") == bus).select("interval_start_utc", *cal.STATE_INPUTS)
        m = m.join(st, on="interval_start_utc", how="left")
        if m.filter(pl.col("load_mw").is_null()).height:
            raise ValueError("model hours without a state row (re-run the lt-export-2 export)")
    return m


def mask_of(run: dict) -> set:
    if not run.get("masked_hours"):
        return set()
    return compare.load_mask(json.loads((REPO / run["masked_hours"]).read_text()))


def index_for(zone: str, year: int) -> pl.DataFrame:
    return pl.concat([pl.read_parquet(one_file("gold", f"sim_daily__entsoe_{zone.lower()}", d.isoformat()))
                      for d in days_of(year)], how="diagonal_relaxed")


def index_total(index: pl.DataFrame, spec: str) -> float | None:
    ix = index.filter((pl.col("foresight") == "perfect") & (pl.col("price_source") == "actual") & (pl.col("spec_id") == spec))
    return float(ix["revenue"].sum()) if ix.height else None


def cmd_fit(args, cfg, runs) -> int:
    run = runs[args.run]
    joined = joined_for(run, args.run.replace("-", "_"), args.zone)
    fit_years = cfg["split"]["fit_years"]
    needs_state = any(m in cal.STATE_METHODS for m in cfg["candidates"])
    if needs_state:
        joined = with_state(joined, run, args.run.replace("-", "_"), args.zone)
    cols = ["interval_start_utc", "model", "observed"] + (list(cal.STATE_INPUTS) if needs_state else [])
    pairs = joined.filter(pl.col("interval_start_utc").dt.year().is_in(fit_years)).select(cols)
    out = OUT / cfg["calibration_version"] / args.run / args.zone
    out.mkdir(parents=True, exist_ok=True)
    for method in cfg["candidates"]:
        cols_m = ["interval_start_utc", "model", "observed"] + (list(cal.STATE_INPUTS) if method in cal.STATE_METHODS else [])
        art = cal.fit(method, pairs.select(cols_m), cfg, args.zone, fit_years)
        art["run"] = args.run
        (out / f"{method}.json").write_text(cal.dumps(art), encoding="utf-8")
        print(f"fit {method}: {art['training_hours']} hours, pairs sha256 {art['training_pairs_sha256'][:12]}")
    print(f"written to {out}")
    return 0


def check_frozen(cfg: dict, args, methods: list, art_dir: Path) -> None:
    """A test year is scored only with the method frozen in config before it was looked at (ADR-E04):
    that one method, its fit run, test run and zone, and the very artefact file (SHA-256)."""
    fz = cfg.get("frozen")
    if not fz:
        raise ValueError(f"{args.year} is a test year: freeze a method in the config first")
    want = {"methods": [fz["method"]], "fit_run": fz["fit_run"], "run": fz["test_run"], "zone": fz["zone"]}
    have = {"methods": methods, "fit_run": args.fit_run or args.run, "run": args.run, "zone": args.zone}
    if want != have:
        raise ValueError(f"{args.year} is a test year: frozen {want}, asked {have}")
    if sha256_file(art_dir / f"{fz['method']}.json").removeprefix("sha256:") != fz["artefact_sha256"]:
        raise ValueError(f"{args.year} is a test year: artefact differs from the frozen SHA-256")


def cmd_score(args, cfg, runs) -> int:
    run = runs[args.run]
    methods = args.methods or list(cfg["candidates"])
    art_dir = OUT / cfg["calibration_version"] / (args.fit_run or args.run) / args.zone
    if args.year in cfg["split"]["test_years"]:
        check_frozen(cfg, args, methods, art_dir)          # before any test-year data is read
    full = joined_for(run, args.run.replace("-", "_"), args.zone, masked=False)
    full = full.filter(pl.col("interval_start_utc").dt.year() == args.year)
    if any(m in cal.STATE_METHODS for m in methods):
        full = with_state(full, run, args.run.replace("-", "_"), args.zone)
    joined, _ = compare.apply_mask(full, mask_of(run))     # metrics never see estimated-input hours
    slug_ = args.run.replace("-", "_")
    needs_state = any(m in cal.STATE_METHODS for m in methods)
    model_full = model_frame(run, slug_, args.zone, state=needs_state)
    model_full_state = model_full if needs_state else None
    index = index_for(args.zone, args.year)
    try:
        prev = index_for(args.zone, args.year - 1)
    except ValueError:
        prev = None                                       # naive forecast unavailable; reported as such
    window = cal.score_window(cfg, args.year)
    if window is not None:
        # Pre-registered window (ADR-E10 option a). Calibration is still applied to the full year
        # (daily methods need complete UTC days); only the compared days, the index and the naive
        # forecast are restricted, all to the same calendar period.
        first, last = window
        joined = joined.filter(pl.col("local_date").is_between(first, last))
        index = index.filter(pl.col("local_date").is_between(first, last))
        if prev is not None:
            p_first, p_last = cal.previous_period(first, last)
            prev = prev.filter(pl.col("local_date").is_between(p_first, p_last))
    specs = representative_specs()
    result = {"run": args.run, "fit_run": args.fit_run or args.run, "zone": args.zone, "year": args.year,
              "calibration_version": cfg["calibration_version"], "methods": {},
              "score_window": [d.isoformat() for d in window] if window else None}
    for method in methods:
        art = json.loads((art_dir / f"{method}.json").read_text(encoding="utf-8"))
        label = cal.score_label(art, args.year, args.in_sample)
        # Applied to the model's full run (complete UTC days), then cut to the compared hours.
        mf = model_full_state if method in cal.STATE_METHODS else model_full.select("interval_start_utc", "model")
        c_full = cal.apply(art, mf.filter(pl.col("interval_start_utc").dt.year() == args.year))
        c = c_full.filter(pl.col("interval_start_utc").is_in(joined["interval_start_utc"].implode()))
        if c["interval_start_utc"].to_list() != joined["interval_start_utc"].to_list():
            raise ValueError(f"{method}: calibrated hours do not align with the compared hours")
        cj = joined.with_columns(c["calibrated"].alias("model"))
        daily, dchecks = compare.daily_rows(cj, compare.complete_days(cj, TZ), specs, [f"lt-cal:{method}"])
        rows, echecks = compare.hindcast_eval(daily, index, args.zone, args.year)
        blocking = [x for x in dchecks + echecks if x.severity == "blocking" and not x.passed]
        if blocking:
            raise ValueError(f"{method}: blocking checks failed: {[(x.check_name, x.metrics) for x in blocking][:3]}")
        m = {(r["spec_id"], r["metric"]): r["value"] for r in rows.iter_rows(named=True)}
        per_spec = {}
        for s in specs:
            sid = s.spec_id
            entry = {k: m.get((sid, k)) for k in ("days_compared", "revenue_model_perfect_eur_per_mw",
                     "index_revenue_same_days_eur_per_mw", "revenue_error_model_vs_observed",
                     "capture_model_decided", "tb2_ratio_model_to_observed")}
            naive = index_total(prev, sid) if prev is not None else None
            if naive is not None:
                rule, _ = cal.pass_rule(entry["revenue_model_perfect_eur_per_mw"], entry["index_revenue_same_days_eur_per_mw"],
                                        naive, index_total(index, sid))
                entry["pass_rule"] = rule
            per_spec[sid] = entry
        result["methods"][method] = {"label": label, "artefact_training_sha256": art["training_pairs_sha256"],
                                     "distribution": cal.distribution_checks(c, joined), "specs": per_spec,
                                     "daily_price_smape": m.get((None, "daily_price_smape"))}
    out = OUT / cfg["calibration_version"] / args.run / args.zone / f"score_{args.year}_{'in_sample' if args.in_sample else 'out_of_sample'}.json"
    out.parent.mkdir(parents=True, exist_ok=True)   # the scored run may differ from the fit run
    out.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(f"{args.run} {args.zone} {args.year} ({'in sample' if args.in_sample else 'OUT OF SAMPLE'})"
          + (f"  window {window[0]}..{window[1]} (naive: same period of {args.year - 1})" if window else ""))
    print(f"{'method':18} {'spec':10} {'rev err':>8} {'capture':>8} {'TB2 ratio':>9} {'naive err':>9} {'pass':>5}")
    for method, r in result["methods"].items():
        for sid, e in r["specs"].items():
            pr = e.get("pass_rule") or {}
            ok = (pr.get("within_tolerance") and pr.get("beats_naive")) if pr else None
            print(f"{method:18} {sid:10} {e['revenue_error_model_vs_observed']:+8.1%} {e['capture_model_decided']:8.1%} "
                  f"{e['tb2_ratio_model_to_observed']:9.2f} {pr.get('naive_error', float('nan')):+9.1%} {str(ok):>5}")
        d = r["distribution"]
        print(f"{'':18} mean {d['mean_calibrated']:.1f}/{d['mean_observed']:.1f}  std {d['std_calibrated']:.1f}/{d['std_observed']:.1f}"
              f"  negative h {d['negative_hours_calibrated']}/{d['negative_hours_observed']}  (calibrated/observed)")
    print(f"written to {out}")
    return 0


def cmd_level(args, cfg, runs) -> int:
    lc = cfg.get("level_check")
    if not lc:
        raise ValueError(f"{args.config}: no level_check window")
    if args.run != lc["run"]:
        raise ValueError(f"level_check is pre-registered on {lc['run']}, asked {args.run}")
    first, last = date.fromisoformat(str(lc["first_local_date"])), date.fromisoformat(str(lc["last_local_date"]))
    if {first.year, last.year} & set(cfg["split"]["fit_years"]):
        raise ValueError("the level check may not overlap a fit year")
    run, slug_ = runs[args.run], args.run.replace("-", "_")
    methods = args.methods or list(cfg["candidates"])
    art_dir = OUT / cfg["calibration_version"] / (args.fit_run or args.run) / args.zone
    model_full = model_frame(run, slug_, args.zone, state=any(m in cal.STATE_METHODS for m in methods))
    # Observed: every local day of the window, at its own resolution; a day is used only when its
    # intervals cover the whole local day (23/24/25 h) once.
    obs = []
    d = first
    while d <= last:
        obs.append(pl.read_parquet(one_file("silver", f"power_prices__entsoe_{args.zone.lower()}", d.isoformat())))
        d += timedelta(days=1)
    obs = pl.concat(obs, how="diagonal_relaxed").filter(pl.col("local_date").is_between(first, last))
    if obs["interval_start_utc"].is_duplicated().any() or obs["price"].null_count():
        raise ValueError("observed prices: duplicate intervals or missing values in the window")
    zone = ZoneInfo(TZ)

    def day_minutes(day: date) -> int:
        a = datetime.combine(day, datetime.min.time(), zone)
        b = datetime.combine(day + timedelta(days=1), datetime.min.time(), zone)
        return int((b.astimezone(timezone.utc) - a.astimezone(timezone.utc)).total_seconds() // 60)

    o_day = cal.daily_means(obs, "price", "interval_minutes").rename({"price": "observed", "covered_min": "obs_min"})
    masked = mask_of(run)
    masked_days = {t.astimezone(zone).date() for t in masked}
    result = {"run": args.run, "fit_run": args.fit_run or args.run, "zone": args.zone,
              "calibration_version": cfg["calibration_version"], "window": [first.isoformat(), last.isoformat()],
              "methods": {}}
    for method in methods:
        art = json.loads((art_dir / f"{method}.json").read_text(encoding="utf-8"))
        cols = ["interval_start_utc", "model", *(cal.STATE_INPUTS if method in cal.STATE_METHODS else ())]
        c = cal.apply(art, model_full.select(cols)).with_columns(
            pl.col("interval_start_utc").dt.convert_time_zone(TZ).dt.date().alias("local_date"))
        m_day = cal.daily_means(c.filter(pl.col("local_date").is_between(first, last)), "calibrated", None)
        j = m_day.join(o_day, on="local_date", how="inner")
        full_min = pl.Series([day_minutes(x) for x in j["local_date"]])
        ok = (j["covered_min"] == full_min) & (j["obs_min"] == full_min) & ~j["local_date"].is_in(sorted(masked_days))
        excluded = sorted(str(x) for x in j.filter(~ok)["local_date"])
        j = j.filter(ok)
        diff = j["calibrated"] - j["observed"]
        result["methods"][method] = {
            "days": j.height, "excluded_days": excluded,
            "mean_observed": float(j["observed"].mean()), "mean_calibrated": float(j["calibrated"].mean()),
            "bias_eur_mwh": float(diff.mean()), "abs_bias_eur_mwh": abs(float(diff.mean())),
            "relative_bias": float(diff.mean() / j["observed"].mean()), "mae_eur_mwh": float(diff.abs().mean()),
            "artefact_training_sha256": art["training_pairs_sha256"]}
    out = OUT / cfg["calibration_version"] / args.run / args.zone / f"level_{first}_{last}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(f"{args.run} {args.zone} level check {first}..{last} (daily mean price, EUR/MWh)")
    print(f"{'method':26} {'days':>4} {'observed':>9} {'calibrated':>10} {'bias':>7} {'rel':>6} {'MAE':>6}")
    for method, r in result["methods"].items():
        print(f"{method:26} {r['days']:4d} {r['mean_observed']:9.1f} {r['mean_calibrated']:10.1f} "
              f"{r['bias_eur_mwh']:+7.1f} {r['relative_bias']:+6.1%} {r['mae_eur_mwh']:6.1f}")
    print(f"excluded days: {next(iter(result['methods'].values()))['excluded_days']}")
    print(f"written to {out}")
    return 0


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    f = sub.add_parser("fit")
    s = sub.add_parser("score")
    lv = sub.add_parser("level")
    lv.add_argument("--fit-run", required=True)
    lv.add_argument("--methods", nargs="*")
    lv.add_argument("--run", default="atlas-hist-year-2025-vre")
    lv.add_argument("--zone", default="DE_LU")
    lv.add_argument("--config", required=True)
    for sp in (f, s):
        sp.add_argument("--run", required=True)
        sp.add_argument("--zone", default="DE_LU")
        sp.add_argument("--config", default="config/lt/calibration.yaml",
                        help="calibration config (lt-cal-1 is frozen in config/lt/calibration-lt-cal-1.yaml)")
    s.add_argument("--year", type=int, required=True)
    s.add_argument("--in-sample", action="store_true", help="required when --year is a fit year")
    s.add_argument("--fit-run", help="run whose artefacts to apply (default: --run)")
    s.add_argument("--methods", nargs="*")
    args = p.parse_args()
    cfg = yaml.safe_load((REPO / args.config).read_text(encoding="utf-8"))
    if cfg.get("version") != 1:
        raise SystemExit(f"{args.config}: version 1 required")
    runs = load_runs()
    if args.run not in runs:
        print(f"unknown run {args.run!r}", file=sys.stderr)
        return 2
    try:
        return {"fit": cmd_fit, "score": cmd_score, "level": cmd_level}[args.cmd](args, cfg, runs)
    except (ValueError, OSError, KeyError) as exc:
        print(f"calibrate {args.cmd} failed: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
