"""Command line for the local runner and lake catalog.

  python -m atlas_pipelines markets                      list registry markets and products
  python -m atlas_pipelines list                         list pipelines
  python -m atlas_pipelines run <pipeline> --partition YYYY-MM-DD [--to YYYY-MM-DD]
  python -m atlas_pipelines catalog                      rebuild <lake>/catalog.duckdb
  python -m atlas_pipelines show <asset_key>             current partitions + row counts via DuckDB
  python -m atlas_pipelines fetch-fixture openmeteo --location entsoe:DE_LU --date YYYY-MM-DD
                                                         owner-run: save one real response as a test fixture
  python -m atlas_pipelines fetch-fixture entsoe --zone ES --date YYYY-MM-DD --label normal_A01
                                                         owner-run: same for ENTSO-E (needs ENTSOE_TOKEN)

With Atlas (control plane URL from --atlas or ATLAS_URL, default http://127.0.0.1:8080):
  python -m atlas_pipelines register <pipeline>           register the pipeline definition (POST /pipelines)
  python -m atlas_pipelines submit <pipeline> --partition YYYY-MM-DD [--to ..] [--priority live|backfill|adhoc]
  python -m atlas_pipelines limits sync                   PUT every config/limits/*.yaml as an Atlas limit key
  python -m atlas_pipelines schedule <pipeline> --cron "0 14 * * *" --tz Europe/Brussels [--offset-days 1] [--catchup --start D] [--disable]
  python -m atlas_pipelines backfill <pipeline> --from D --to D [--max-concurrent 4]   then: backfill-status <id>
  python -m atlas_pipelines cancel <run_id>               cancel a run (running workers stop at their next heartbeat)
  python -m atlas_pipelines worker [--max-tasks N] [--exit-when-idle]
                                                         claim and run tasks (same task code as `run`)

Secrets: ENTSOE_TOKEN is read from the environment, or from the repo's .env
(KEY=VALUE lines) when unset. It is never printed; URLs are shown redacted.

Locations come from LAKE_ROOT and ATLAS_MARKETS_DIR (core/config.py), or
--lake-root. Exit code is non-zero when a run does not succeed.
Who calls it: Makefile targets (pipelines-run, lake-catalog, demo-b0).
"""

from __future__ import annotations

import argparse
import json

import duckdb

from atlas_pipelines.core import config
from atlas_pipelines.core.catalog import MissingFilesError, build_catalog
from atlas_pipelines.core.lake import check_asset_key, resolve_lake_root
from atlas_pipelines.core.manifest import list_pointers
from atlas_pipelines.core.markets import load_registry
from atlas_pipelines.core.runner import run_pipeline
from atlas_pipelines.defs import build_pipelines


def submit_key(pipeline: str, day, priority: str, rerun_at=None) -> str:
    """Idempotency key of a CLI submit: the same partition submitted twice returns the same run.
    A deliberate re-run (--rerun) gets its own key, stamped with when it was asked for."""
    key = f"cli:{pipeline}:{day.isoformat()}:{priority}"
    return key if rerun_at is None else f"{key}:rerun-{rerun_at.strftime('%Y%m%dT%H%M%SZ')}"


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="atlas_pipelines")
    ap.add_argument("--lake-root", default=None, help="path or file:// URI (default: $LAKE_ROOT or ./lake)")
    ap.add_argument("--atlas", default=None, help="control plane URL (default: $ATLAS_URL or http://127.0.0.1:8080)")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("markets")
    sub.add_parser("list")
    r = sub.add_parser("run")
    r.add_argument("pipeline")
    r.add_argument("--partition", required=True)
    r.add_argument("--to", help="last partition (inclusive): run each day from --partition to --to")
    cat = sub.add_parser("catalog")
    cat.add_argument("--from-atlas", action="store_true",
                     help="use Atlas's current pointers (GET /assets) instead of the local runner's")
    reg = sub.add_parser("register")
    reg.add_argument("pipeline")
    sm = sub.add_parser("submit")
    sm.add_argument("pipeline")
    sm.add_argument("--partition", required=True)
    sm.add_argument("--to")
    sm.add_argument("--priority", default="adhoc", choices=["live", "backfill", "adhoc"])
    sm.add_argument("--deadline-in", type=float, help="explicit deadline: this many seconds from now (else the pipeline's rule)")
    sm.add_argument("--deadline-at", type=float, help="explicit deadline as a Unix timestamp (else the pipeline's rule)")
    sm.add_argument("--rerun", action="store_true",
                    help="ask for a new run even if this partition was submitted before (key records when)")
    lm = sub.add_parser("limits")
    lm.add_argument("action", choices=["sync"])
    sc = sub.add_parser("schedule")
    sc.add_argument("pipeline")
    sc.add_argument("--cron", required=True)
    sc.add_argument("--tz", required=True)
    sc.add_argument("--offset-days", type=int, default=0)
    sc.add_argument("--catchup", action="store_true")
    sc.add_argument("--start")
    sc.add_argument("--disable", action="store_true")
    sc.add_argument("--grain", choices=["day", "month"], default="day",
                    help="month: partition = first day of a month (E6)")
    sc.add_argument("--offset-months", type=int, default=0, help="month grain: partition month = fire month + this")
    sc.add_argument("--refetch-after", default="",
                    help="comma-separated days, e.g. 3,30: re-fetch each partition once, that long after it ended")
    sa = sub.add_parser("schedules", help="apply every schedule in a config/schedules/*.yaml file")
    sa.add_argument("action", choices=["apply"])
    sa.add_argument("file")
    bf = sub.add_parser("backfill")
    bf.add_argument("pipeline")
    bf.add_argument("--from", dest="from_", required=True)
    bf.add_argument("--to", required=True)
    bf.add_argument("--max-concurrent", type=int, default=4)
    bf.add_argument("--grain", choices=["day", "month"], default="day")
    sr = sub.add_parser("schedule-report")
    sr.add_argument("pipeline")
    sr.add_argument("--since", help="YYYY-MM-DD (default: 30 days ago)")
    bs = sub.add_parser("backfill-status")
    bs.add_argument("backfill_id")
    cn = sub.add_parser("cancel")
    cn.add_argument("run_id")
    wk = sub.add_parser("worker")
    wk.add_argument("--worker-id", default=None)
    wk.add_argument("--max-tasks", type=int, default=None)
    wk.add_argument("--exit-when-idle", action="store_true")
    wk.add_argument("--lease-seconds", type=int, default=30, help="lease per claim/heartbeat (ADR-004 default 30)")
    wk.add_argument("--wait", type=float, default=20,
                    help="long-poll seconds per claim, woken by LISTEN/NOTIFY (ADR-007); 0 = poll every 2 s")
    s = sub.add_parser("show")
    s.add_argument("asset_key")
    rc = sub.add_parser("reconcile", help="B6: monthly silver aggregates vs the owner's official references")
    rc.add_argument("market")
    rc.add_argument("--month", required=True, help="YYYY-MM")
    rc.add_argument("--from-atlas", action="store_true", help="use Atlas's current pointers (ATLAS_URL), not the local runner's")
    sm_ = sub.add_parser("sim", help="C6 custom study (run); C7 oracle cross-check (crosscheck) and solver measurements (measure)")
    sm_.add_argument("action", choices=["run", "crosscheck", "measure"])
    sm_.add_argument("--spec", default=None, help="battery spec YAML (run: required; crosscheck/measure: default the 1h/2h/4h representative specs)")
    sm_.add_argument("--zone", default=None, help="run: the zone; crosscheck/measure: one zone (default every zone)")
    sm_.add_argument("--per-zone", type=int, default=10, help="crosscheck: days sampled per zone, evenly spread")
    sm_.add_argument("--market", default="entsoe")
    sm_.add_argument("--from", dest="date_from", required=True)
    sm_.add_argument("--to", dest="date_to", required=True)
    sm_.add_argument("--foresight", default="perfect,persistence,weekday_lag7",
                     help="comma list; perfect is always included")
    sm_.add_argument("--sweep", nargs="*", default=[], help="e.g. duration=1,2,4 rte=0.85,0.88 cycles=1,1.5")
    sm_.add_argument("--from-atlas", action="store_true", help="read prices through Atlas's current pointers")
    sm_.add_argument("--out", default=None, help="output folder (default reports/studies/<spec>_<zone>_<from>_<to>)")
    sm_.add_argument("--public", action="store_true", help="mark the summary public: refused unless the zone passes the publishing gate")
    fb = sub.add_parser("forecast", help="Phase D: walk-forward backtest (decide on the forecast, settle at actual prices)")
    fb.add_argument("action", choices=["backtest", "rolling"])
    fb.add_argument("--zone", required=True)
    fb.add_argument("--from", dest="date_from", default=None, help="first test day (backtest)")
    fb.add_argument("--to", dest="date_to", default=None, help="last test day (backtest)")
    fb.add_argument("--backtest", default=None, help="rolling: a backtest output folder (uses its forecasts.parquet)")
    fb.add_argument("--folds", type=int, default=1)
    fb.add_argument("--models", default="naive", help="comma list; 'naive' = naive_persistence,naive_weekday_lag7")
    fb.add_argument("--train-days", type=int, default=365)
    fb.add_argument("--retrain-every", type=int, default=7, help="days between refits (owner Q1: weekly)")
    fb.add_argument("--reference", default="naive_persistence", help="DM-test reference model (e.g. lear)")
    fb.add_argument("--seeds", default="0", help="lgbm: comma list of seeds, one model per seed (plan: 5 seeds)")
    fb.add_argument("--dispatch", default="median", help="comma list: median (plan default), iqr (D5 quantile-aware diagnostic)")
    fb.add_argument("--calibration-days", type=int, default=56, help="CQR (<model>_cqr): held-out calibration days")
    fb.add_argument("--from-atlas", action="store_true", help="read through Atlas's current pointers")
    fb.add_argument("--out", default=None)
    sv = sub.add_parser("serve", help="D10: read-only serving API on 127.0.0.1 (the only data contract for UIs)")
    sv.add_argument("--port", type=int, default=8090)
    ir = sub.add_parser("internal-report", help="C8: copy the current monthly cross-market report to reports/internal/")
    ir.add_argument("--month", nargs="+", required=True, help="YYYY-MM (one or more)")
    ir.add_argument("--from-atlas", action="store_true", help="use Atlas's current pointers (ATLAS_URL)")
    ir.add_argument("--out-dir", default="reports/internal")
    dq = sub.add_parser("dq-report", help="B6: daily data-quality report from run manifests")
    dq.add_argument("--date", required=True, help="UTC day YYYY-MM-DD (runs finished that day)")
    f = sub.add_parser("fetch-fixture")
    f.add_argument("source", choices=["openmeteo", "entsoe", "openmeteo-run"])
    f.add_argument("--run", help="openmeteo-run: UTC init time, e.g. 2026-11-17T00:00 (D1)")
    f.add_argument("--location", help="openmeteo: <market>:<zone>")
    f.add_argument("--zone", help="entsoe: zone code, e.g. ES")
    f.add_argument("--label", help="entsoe: file label, e.g. normal_A01")
    f.add_argument("--data", default="prices",
                   choices=["prices", "load_actual", "load_forecast_da", "generation_actual", "wind_solar_forecast_da",
                            "reserves_daily", "imbalance_prices"],
                   help="entsoe: data item (prices = A44 day-ahead; others: sources/entsoe/requests.py)")
    f.add_argument("--date", default=None)
    f.add_argument("--out", default=str(config.REPO_ROOT / "pipelines" / "tests" / "fixtures"))
    args = ap.parse_args(argv)
    _load_dotenv(config.REPO_ROOT / ".env", ("ENTSOE_TOKEN", "EIA_API_KEY", "GRID_STATUS", "GRIDSTATUS_API_KEY"))

    lake = args.lake_root or config.lake_root()
    registry = load_registry(config.markets_dir())

    if args.cmd == "markets":
        for m in registry.values():
            for code, p in m.products.items():
                rules = ", ".join(f"{r.minutes} min from {r.effective_from}" for r in p.intervals)
                print(f"{m.id:<12} {code:<5} {p.canonical_market:<14} {m.timezone:<18} {m.currency}  {rules or 'intervals not confirmed'}")
        return 0

    if args.cmd == "dq-report":
        from atlas_pipelines.validation import report

        path = report.write(lake, args.date)
        print(path.read_text(encoding="utf-8"))
        print(f"written: {path}")
        return 0

    if args.cmd == "reconcile":
        pointers = None
        if args.from_atlas:
            import os

            from atlas_pipelines.worker import AtlasClient, AtlasError, urllib_send
            try:
                pointers = atlas_pointers(AtlasClient(urllib_send(os.environ.get("ATLAS_URL", "http://127.0.0.1:8080"))))
            except AtlasError as e:
                print(f"atlas: {e}")
                return 1
        return reconcile_command(args.market, args.month, lake, pointers)

    if args.cmd == "sim":
        return sim_command(args, lake, registry)

    if args.cmd == "serve":
        from atlas_pipelines.serving.api import serve
        print(f"serving API on http://127.0.0.1:{args.port} (internal; views over {lake}/catalog.duckdb)")
        serve(lake, port=args.port)
        return 0

    if args.cmd == "forecast":
        return forecast_command(args, lake, registry)

    if args.cmd == "internal-report":
        return internal_report_command(args, lake)

    if args.cmd == "fetch-fixture":
        if args.source == "entsoe":
            return fetch_fixture_entsoe(args, registry)
        if args.source == "openmeteo-run":
            return fetch_fixture_openmeteo_run(args, registry)
        if not args.date:
            print("--date is required for this source")
            return 2
        if not args.location:
            print("--location is required for openmeteo")
            return 2
        return fetch_fixture(args, registry)

    pipelines = build_pipelines(registry)
    if args.cmd == "list":
        for name, p in sorted(pipelines.items()):
            print(f"{name:<32} {p.description}")
        return 0

    if args.cmd == "run":
        if args.pipeline not in pipelines:
            print(f"unknown pipeline {args.pipeline!r}; try `list`")
            return 2
        from datetime import timedelta

        from atlas_pipelines.core.markets import parse_partition_date

        first = parse_partition_date(args.partition)
        last = parse_partition_date(args.to) if args.to else first
        if last < first or (last - first).days > 366:
            print("--to must be on or after --partition, within 366 days")
            return 2
        code, day, down = 0, first, 0
        while day <= last:
            rc, result = _run_one(pipelines[args.pipeline], day.isoformat(), lake)
            code |= rc
            reason = source_unreachable(result)
            down = down + 1 if reason else 0
            # A source that is down (or throttling us) fails every task the same way: stop instead
            # of spending a full timeout per task per day. 429: at once (respect the source).
            if reason == "rate_limited" or down >= UNREACHABLE_DAYS_TO_STOP:
                print(f"stopped at {day}: the source is unreachable ({reason}) on {down} day(s) in a row; "
                      f"nothing was published for them. Re-run later: --partition {day} --to {last}")
                return 1
            day += timedelta(days=1)
        return code

    if args.cmd in ("register", "submit", "worker", "limits", "cancel", "schedule", "backfill", "backfill-status",
                    "schedule-report", "schedules"):
        return atlas_command(args, pipelines, lake)

    if args.cmd == "catalog":
        pointers = None
        if args.from_atlas:
            import os

            from atlas_pipelines.worker import AtlasClient, AtlasError, urllib_send

            client = AtlasClient(urllib_send(args.atlas or os.environ.get("ATLAS_URL", "http://127.0.0.1:8080")))
            try:
                pointers = atlas_pointers(client)
            except AtlasError as e:
                print(f"atlas: {e}")
                return 1
        try:
            path, counts = build_catalog(lake, pointers)
        except MissingFilesError as e:
            print(f"catalog NOT rebuilt: {len(e.paths)} current pointer(s) name files that are not in {lake}:")
            for f in e.paths[:20]:
                print(f"  {f}")
            print("  (pointers and lake disagree: was another lake root used against this database?)")
            return 1
        print(f"catalog: {path}")
        for k, n in sorted(counts.items()):
            print(f"  {k:<36} {n} current partition(s)")
        return 0

    if args.cmd == "show":
        key = check_asset_key(args.asset_key)
        pointers = [p for p in list_pointers(lake) if p["asset_key"] == key]
        if not pointers:
            print(f"{key}: no current partitions")
            return 1
        for p in pointers:
            print(json.dumps({k: p[k] for k in ("partition_key", "uri", "row_count", "content_hash")}))
        db = resolve_lake_root(lake) / "catalog.duckdb"
        layer, name = key.split(".", 1)
        con = duckdb.connect(str(db), read_only=True)
        try:
            # Show timestamps in UTC, not the PC's local zone (silver/gold are UTC-only).
            con.execute("SET TimeZone = 'UTC'")
            total = con.execute(f'SELECT count(*) FROM "{layer}"."{name}"').fetchone()[0]
            head = con.execute(f'SELECT * FROM "{layer}"."{name}" LIMIT 3')
            cols = [d[0] for d in head.description]
            sample = head.fetchall()
        except duckdb.Error as e:
            print(f"query failed ({e}); run `catalog` first")
            return 1
        finally:
            con.close()
        print(f'via DuckDB: SELECT count(*) FROM {layer}.{name} -> {total}')
        print("  " + " | ".join(cols))
        for row in sample:
            print("  " + " | ".join(str(v) for v in row))
        return 0
    return 2


def reconcile_command(market_id: str, month: str, lake: str, pointers: list[dict] | None = None) -> int:
    """Every reference for `month` in config/reconciliation/<market>.yaml vs current silver:
    the local runner's pointers, or Atlas's when `pointers` is given (reconcile --from-atlas)."""
    from pathlib import Path

    from atlas_pipelines.core.manifest import read_pointer
    from atlas_pipelines.validation import reconcile as rec

    refs = [r for r in rec.load_references(market_id) if str(r["month"]) == month]
    if not refs:
        print(f"no references for {market_id} {month} in config/reconciliation/{market_id}.yaml "
              "(the owner adds them from an official publication; see config/reconciliation/README.md)")
        return 2
    lines, code = [f"# Reconciliation {market_id} {month}", ""], 0
    for ref in refs:
        ref = {**ref, "month": month}
        if pointers is None:
            def pointer_for(asset, day):
                return read_pointer(lake, asset, day)
        else:
            index = {(p["asset_key"], p["partition_key"]): p for p in pointers}

            def pointer_for(asset, day):
                return index.get((asset, day))
        frames, bad = rec.load_month(lake, ref["asset"], month, pointer_for)
        c = rec.reconcile(ref, frames, bad)
        code |= 0 if c.passed else 1
        line = f"- {'PASS' if c.passed else 'FAIL'} {c.check_name}: {json.dumps(c.metrics, default=str)}"
        lines.append(line)
        print(line)
    out = Path(lake) / "reports" / "reconciliation" / f"{market_id}_{month}.md"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"written: {out}")
    return code


def schedule_body(spec: dict) -> dict:
    """One schedule spec (CLI flags or a config/schedules entry) -> the PUT /pipelines/{name}/schedule body."""
    body = {"cron": spec["cron"], "tz": spec["tz"], "partition_offset_days": spec.get("offset_days", 0),
            "catchup": bool(spec.get("catchup", False)), "enabled": spec.get("enabled", True),
            "partition_grain": spec.get("grain", "day"), "partition_offset_months": spec.get("offset_months", 0),
            "refetch_after_days": list(spec.get("refetch_after_days") or [])}
    if spec.get("start"):
        body["start_partition"] = str(spec["start"])
    return body


def load_schedules(path) -> dict[str, dict]:
    """config/schedules/*.yaml: {version: 1, schedules: {<pipeline>: {cron, tz, ...}}}, checked before any call."""
    from pathlib import Path

    import yaml

    raw = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    if raw.get("version") != 1 or not isinstance(raw.get("schedules"), dict):
        raise ValueError(f"{path}: needs version: 1 and a schedules mapping")
    allowed = {"cron", "tz", "offset_days", "catchup", "start", "enabled", "grain", "offset_months",
               "refetch_after_days", "why"}
    for name, spec in raw["schedules"].items():
        unknown = set(spec) - allowed
        if unknown or "cron" not in spec or "tz" not in spec:
            raise ValueError(f"{path}: schedule {name}: needs cron and tz; unknown keys {sorted(unknown)}")
    return raw["schedules"]


def atlas_command(args, pipelines, lake: str) -> int:
    """register / submit / worker against a running control plane."""
    import os
    import socket
    from datetime import timedelta

    from atlas_pipelines.core.markets import parse_partition_date
    from atlas_pipelines.worker import AtlasClient, AtlasError, pipeline_definition, urllib_send, work

    url = args.atlas or os.environ.get("ATLAS_URL", "http://127.0.0.1:8080")
    client = AtlasClient(urllib_send(url))
    try:
        if args.cmd == "limits":
            from atlas_pipelines.core.limits import load_limit

            limits_dir = config.REPO_ROOT / "config" / "limits"
            code = 0
            for f in sorted(limits_dir.glob("*.yaml")):
                lim = load_limit(f.stem, limits_dir)
                status, out = client.call("PUT", f"/limit-keys/{lim.key}",
                                          {"max_concurrency": lim.max_concurrency, "rpm": lim.rpm})
                print(f"limit key {lim.key}: HTTP {status} {out}")
                code |= 0 if status == 200 else 1
            return code
        if args.cmd == "schedule":
            body = schedule_body({"cron": args.cron, "tz": args.tz, "offset_days": args.offset_days,
                                  "catchup": args.catchup, "start": args.start, "enabled": not args.disable,
                                  "grain": args.grain, "offset_months": args.offset_months,
                                  "refetch_after_days": [int(x) for x in args.refetch_after.split(",") if x.strip()]})
            status, out = client.call("PUT", f"/pipelines/{args.pipeline}/schedule", body)
            print(f"schedule {args.pipeline}: HTTP {status} {out}")
            return 0 if status == 200 else 1
        if args.cmd == "schedules":
            code = 0
            for name, spec in load_schedules(args.file).items():
                if name not in pipelines:
                    print(f"unknown pipeline {name!r} in {args.file}")
                    return 2
                status, out = client.call("POST", "/pipelines", pipeline_definition(pipelines[name]))
                if status not in (200, 201):
                    print(f"register {name}: HTTP {status} {out}")
                    return 1
                status, out = client.call("PUT", f"/pipelines/{name}/schedule", schedule_body(spec))
                print(f"schedule {name}: HTTP {status} {out if status != 200 else ''}".rstrip())
                code |= 0 if status == 200 else 1
            return code
        if args.cmd == "backfill":
            status, out = client.call("POST", "/backfills", {"pipeline": args.pipeline, "from_partition": args.from_,
                                                            "to_partition": args.to, "max_concurrent_runs": args.max_concurrent,
                                                            "partition_grain": args.grain})
            detail = "" if status == 201 else out
            print(f"backfill {args.pipeline}: HTTP {status} id={(out or {}).get('id')} {detail}")
            return 0 if status == 201 else 1
        if args.cmd == "schedule-report":
            q = f"?pipeline={args.pipeline}" + (f"&since={args.since}" if args.since else "")
            status, rows = client.call("GET", "/reports/schedule" + q)
            if status != 200:
                print(f"report: HTTP {status} {rows}")
                return 1
            print(schedule_report_text(rows))
            return 0
        if args.cmd == "backfill-status":
            status, out = client.call("GET", f"/backfills/{args.backfill_id}")
            print(json.dumps(out, indent=2))
            return 0 if status == 200 else 1
        if args.cmd == "cancel":
            status, out = client.call("POST", f"/runs/{args.run_id}/cancel")
            print(f"cancel {args.run_id}: HTTP {status} status={(out or {}).get('status')}")
            return 0 if status == 200 else 1
        if args.cmd == "register":
            if args.pipeline not in pipelines:
                print(f"unknown pipeline {args.pipeline!r}; try `list`")
                return 2
            status, out = client.call("POST", "/pipelines", pipeline_definition(pipelines[args.pipeline]))
            print(f"register {args.pipeline}: HTTP {status} version={out.get('version') if out else None}")
            return 0 if status in (200, 201) else 1
        if args.cmd == "submit":
            first = parse_partition_date(args.partition)
            last = parse_partition_date(args.to) if args.to else first
            trigger = {"live": "schedule", "backfill": "backfill", "adhoc": "manual"}[args.priority]
            code, day = 0, first
            from datetime import datetime, timezone
            rerun_at = datetime.now(timezone.utc) if args.rerun else None
            while day <= last:
                key = submit_key(args.pipeline, day, args.priority, rerun_at)
                body = {"idempotency_key": key, "pipeline": args.pipeline, "partition_key": day.isoformat(),
                        "trigger": trigger, "priority_class": args.priority}
                if args.deadline_in is not None or args.deadline_at is not None:
                    from datetime import datetime, timezone
                    dl = (datetime.fromtimestamp(args.deadline_at, timezone.utc) if args.deadline_at is not None
                          else datetime.now(timezone.utc) + timedelta(seconds=args.deadline_in))
                    body["deadline_at"] = dl.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
                    body["idempotency_key"] = f"{key}:{dl.timestamp():.0f}"
                status, out = client.call("POST", "/runs", body)
                print(f"submit {args.pipeline} {day}: HTTP {status} run={(out or {}).get('id') or out}")
                code |= 0 if status in (200, 201) else 1
                day += timedelta(days=1)
            return code
        worker_id = args.worker_id or f"{socket.gethostname()}-{os.getpid()}"

        def show(o):
            print(f"{o.pipeline}.{o.task} {o.partition_key} attempt={o.attempt_id[:8]} -> "
                  f"{o.reported} task={o.task_status} run={o.run_status} {o.detail[:120]}")
        n = work(client, pipelines, lake, worker_id, max_tasks=args.max_tasks,
                 exit_when_idle=args.exit_when_idle, lease_seconds=args.lease_seconds,
                 wait_seconds=0 if args.exit_when_idle else args.wait, on_outcome=show)
        print(f"worker {worker_id}: {n} task(s)")
        return 0
    except AtlasError as e:
        print(f"atlas: {e}")
        return 1


def schedule_report_text(rows: list[dict]) -> str:
    """Human table for GET /reports/schedule; lag counted only for fully-up days."""
    def hhmm(ts):
        return ts[11:16] if ts else "-"

    lines = [f"{'partition':<11} {'status':<10} {'fired':>5} {'done':>5} {'lag_min':>7} {'waits':>5} "
             f"{'published between (UTC)':<24} {'uptime':>7}  counted"]
    counted = []
    for r in rows:
        lag = r.get("lag_seconds")
        between = f"{hhmm(r.get('last_not_ready_at'))}-{hhmm(r.get('first_success_at'))}" if r.get("last_not_ready_at") else "-"
        ok = r["fully_up"] and r["status"] == "SUCCEEDED"
        if ok:
            counted.append(lag / 60)
        lines.append(f"{r['partition_key']:<11} {r['status']:<10} {hhmm(r['fired_at']):>5} {hhmm(r.get('finished_at')):>5} "
                     f"{(f'{lag / 60:.1f}' if lag is not None else '-'):>7} {r['not_ready_attempts']:>5} {between:<24} "
                     f"{r['uptime_coverage'] * 100:>6.0f}%  {'yes' if ok else 'no (downtime or not finished)'}")
    if counted:
        counted.sort()
        lines.append(f"{len(counted)} of {len(rows)} days counted (Atlas up the whole time); lag minutes: "
                     f"median {counted[len(counted) // 2]:.1f}, max {counted[-1]:.1f}")
    else:
        lines.append(f"0 of {len(rows)} days counted yet")
    return "\n".join(lines)


def atlas_pointers(client, prefixes: tuple[str, ...] | None = None) -> list[dict]:
    """Every current pointer Atlas holds: only fenced, check-passing materializations (ADR-013)."""
    from atlas_pipelines.worker import AtlasError

    status, assets = client.call("GET", "/assets")
    if status != 200:
        raise AtlasError(status, assets, "GET /assets")
    out = []
    for a in assets or []:
        if prefixes is not None and not a['key'].startswith(prefixes):
            continue
        status, parts = client.call("GET", f"/assets/{a['key']}/partitions?limit=20000")
        if status != 200:
            raise AtlasError(status, parts, f"GET /assets/{a['key']}/partitions")
        for p in parts or []:
            if p.get("current"):
                out.append({"asset_key": a["key"], "partition_key": p["partition_key"], "uri": p["current"]["uri"],
                            "content_hash": p["current"]["content_hash"]})
    return out


UNREACHABLE_DAYS_TO_STOP = 2
UNREACHABLE_CLASSES = ("network", "server_error", "rate_limited")


def source_unreachable(result) -> str | None:
    """The error class if NOTHING in the run succeeded and every task that ran failed
    retryably because the source couldn't be reached (network, 5xx, 429); else None."""
    ran = [t for t in result.tasks if t.status != "CANCELED"]
    if not ran or any(t.status == "SUCCEEDED" for t in ran):
        return None
    classes = {t.error_class for t in ran}
    if all(t.retryable for t in ran) and classes <= set(UNREACHABLE_CLASSES):
        return "rate_limited" if "rate_limited" in classes else sorted(classes)[0]
    return None


def _run_one(pipeline, partition: str, lake: str):
    result = run_pipeline(pipeline, partition, lake)
    print(f"run {result.run_id} {partition}: {result.status}")
    for t in result.tasks:
        after = f" (after {t.retry_after_s:g}s)" if t.retry_after_s else ""
        retry = f" retryable{after}" if t.retryable else ""
        print(f"  {t.task:<16} {t.status:<16} {t.error_class or ''}{retry}")
        for m in t.materializations:
            print(f"    {m['asset_key']}  rows={m['row_count']}  {m['content_hash'][:23]}...")
            print(f"      {m['uri']}")
        for c in t.checks:
            print(f"    check {c['check_name']:<30} {c['severity']:<8} {'PASS' if c['passed'] else 'FAIL'}")
    print(f"manifest: {result.manifest_path}")
    return (0 if result.status == "SUCCEEDED" else 1), result


def _load_dotenv(path, names) -> None:
    """Set the named variables from a KEY=VALUE .env file when they are not set already.

    Only the listed names are read; values are never printed or logged.
    """
    import os

    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        key, sep, value = line.strip().partition("=")
        key = key.removeprefix("export ").strip()
        if sep and key in names and not os.environ.get(key):
            os.environ[key] = value.strip().strip('"').strip("'")


def fetch_fixture_entsoe(args, registry) -> int:
    """One real A44 request (with the registry's request parameters) saved unchanged.

    Run by the owner (network, ENTSOE_TOKEN). Never overwrites; writes a
    .meta.json with the redacted URL, status, fetch time and SHA-256.
    """
    import os
    from datetime import datetime, timezone
    from pathlib import Path

    from atlas_pipelines.core.hashing import sha256_bytes
    from atlas_pipelines.core.http import RateLimiter, http_get
    from atlas_pipelines.core.limits import load_limit
    from atlas_pipelines.core.markets import iso_utc, parse_partition_date
    from atlas_pipelines.sources.entsoe import day_ahead as da

    market = registry["entsoe"]
    neighbours = ((market.raw or {}).get("entsoe") or {}).get("neighbour_zones") or {}
    if (args.zone not in market.zones and args.zone not in neighbours) or not args.label:
        print(f"--zone must be one of {market.zones} or a neighbour {sorted(neighbours)}, and --label is required")
        return 2
    if args.zone in neighbours and (getattr(args, "data", None) or "prices") != "prices":
        print("neighbour zones: prices only (Phase D features)")
        return 2
    token = os.environ.get("ENTSOE_TOKEN")
    if not token:
        print("ENTSOE_TOKEN is not set (environment or .env)")
        return 2
    day = parse_partition_date(args.date)
    out_dir = Path(args.out) / "entsoe"
    stem = f"{args.zone}_{day.isoformat()}_{args.label}"
    body_path, meta_path = out_dir / f"{stem}.xml", out_dir / f"{stem}.meta.json"
    if body_path.exists() or meta_path.exists():
        print(f"refusing to overwrite {body_path}")
        return 1
    limiter = RateLimiter(load_limit("entsoe", config.REPO_ROOT / "config" / "limits").rpm)
    item = getattr(args, "data", None) or "prices"
    if item == "prices" and args.zone in neighbours:
        # Neighbour zone (Phase D): same A44 request, EIC from the registry's neighbour list, the
        # day window in Europe/Brussels (the delivery-day rule per zone is settled from these fixtures).
        query = {**da.request_params(market, market.zones[0], day), "in_Domain": neighbours[args.zone]["eic"],
                 "out_Domain": neighbours[args.zone]["eic"]}
    elif item == "prices":
        query = da.request_params(market, args.zone, day)
    else:
        from atlas_pipelines.sources.entsoe import requests as er

        query = er.request_params(item, market, da.series_rule(market, args.zone).eic, day)
    params = {**query, "securityToken": token}
    res = http_get(da.BASE_URL, params, limiter=limiter, secret_params=("securityToken",))
    print(f"{res.url_redacted} -> {res.status} {res.outcome} {res.error_class or ''}")
    if res.outcome == "unknown":
        print(f"not saved: {res.detail}")
        return 1
    out_dir.mkdir(parents=True, exist_ok=True)
    if res.body[:2] == b"PK":  # ZIP answer (e.g. 17.1.B&C): saved unchanged, named by what it is
        body_path = body_path.with_suffix(".zip")
        if body_path.exists():
            print(f"refusing to overwrite {body_path}")
            return 1
    body_path.write_bytes(res.body)
    meta = {
        "source": "entsoe", "zone": args.zone, "date": day.isoformat(), "data": item, "url": res.url_redacted,
        "http_status": res.status, "outcome": res.outcome, "fetched_at": iso_utc(datetime.now(timezone.utc)),
        "sha256": sha256_bytes(res.body), "bytes": len(res.body),
    }
    meta_path.write_text(json.dumps(meta, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(f"saved {body_path} ({len(res.body)} bytes)")
    return 0 if res.outcome == "succeeded" else 1


def fetch_fixture(args, registry) -> int:
    """One real request through the source's limit key; body saved unchanged.

    Run by the owner (network). Never overwrites an existing fixture.
    """
    from datetime import date, datetime, timezone
    from pathlib import Path

    from atlas_pipelines.core.hashing import sha256_bytes
    from atlas_pipelines.core.http import RateLimiter, http_get
    from atlas_pipelines.core.limits import load_limit
    from atlas_pipelines.core.markets import iso_utc, parse_partition_date
    from atlas_pipelines.sources.openmeteo import archive

    locations = {l.id: l for l in archive.load_locations(config.REPO_ROOT / "config" / "locations" / "openmeteo.yaml", registry)}
    if args.location not in locations:
        print(f"unknown location {args.location!r}; known: {sorted(locations)}")
        return 2
    loc = locations[args.location]
    day: date = parse_partition_date(args.date)
    out_dir = Path(args.out) / "openmeteo"
    stem = archive.fixture_stem(loc, day)  # includes the point: a new point never overwrites old files
    body_path, meta_path = out_dir / f"{stem}.json", out_dir / f"{stem}.meta.json"
    if body_path.exists() or meta_path.exists():
        print(f"refusing to overwrite {body_path}")
        return 1
    limiter = RateLimiter(load_limit("openmeteo", config.REPO_ROOT / "config" / "limits").rpm)
    res = http_get(archive.BASE_URL, archive.request_params(loc, registry[loc.market], day), limiter=limiter)
    print(f"{res.url_redacted} -> {res.status} {res.outcome} {res.error_class or ''}")
    if res.outcome == "unknown":
        print(f"not saved: {res.detail}")
        return 1
    out_dir.mkdir(parents=True, exist_ok=True)
    body_path.write_bytes(res.body)
    meta = {
        "source": "openmeteo", "location_id": loc.id, "date": day.isoformat(),
        "point": {"latitude": loc.latitude, "longitude": loc.longitude, "label": loc.label},
        "url": res.url_redacted, "http_status": res.status, "outcome": res.outcome,
        "fetched_at": iso_utc(datetime.now(timezone.utc)), "sha256": sha256_bytes(res.body),
        "bytes": len(res.body), "expected_failed_checks": [],
    }
    meta_path.write_text(json.dumps(meta, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(f"saved {body_path} ({len(res.body)} bytes)")
    return 0 if res.outcome == "succeeded" else 1


def sim_command(args, lake: str, registry) -> int:
    """C6: run a custom study through the index engine; prices from current silver (hash-checked)."""
    from datetime import date
    from pathlib import Path

    from atlas_pipelines.defs.sim_spreads import simulation_section
    from atlas_pipelines.sim import publishing, study
    from atlas_pipelines.sim.battery import SpecError, load_spec
    from atlas_pipelines.sim.forecasters.base import known_at_rule
    from atlas_pipelines.sim.forecasters.model_test import MODEL_TEST
    from atlas_pipelines.sim.forecasters.naive import NAIVE

    market = registry[args.market]
    if args.action in ("crosscheck", "measure"):
        return sim_c7_command(args, lake, market)
    if not args.spec or not args.zone:
        print("sim run needs --spec and --zone")
        return 2
    if args.zone not in market.zones:
        print(f"unknown zone {args.zone!r}; {market.id} has {market.zones}")
        return 2
    if args.public:
        try:
            publishing.require_public(market, [args.zone])
        except publishing.PublishingError as e:
            print(f"refused: {e}")
            return 3
    try:
        specs = study.variants(load_spec(Path(args.spec)), study.parse_sweep(args.sweep))
    except (SpecError, ValueError) as e:
        print(f"spec/sweep error: {e}")
        return 2
    wanted = {f.strip() for f in args.foresight.split(",") if f.strip()} - {"perfect"}
    forecasters = [f for f in (*NAIVE, MODEL_TEST) if f.name in wanted]
    if wanted - {f.name for f in forecasters}:
        print(f"unknown foresight {sorted(wanted - {f.name for f in forecasters})}; known: perfect, persistence, weekday_lag7, model:test")
        return 2
    ids: dict[str, str] = {}
    zone_load = price_loader(lake, market, args.from_atlas, ids)
    load = lambda d: zone_load(args.zone, d)  # noqa: E731

    first, last = date.fromisoformat(args.date_from), date.fromisoformat(args.date_to)
    sec = simulation_section(market)
    daily, skipped = study.run_study(specs, args.zone, first, last, load, ids, market, forecasters,
                                     known_at_rule(sec["price_known_at"], market.tz))
    month = study.monthly(daily, specs)
    out = Path(args.out or Path("reports") / "studies" / f"{specs[0].spec_id.split('[')[0]}_{args.zone}_{first}_{last}")
    summary = study.write(out, daily, month, specs, args.zone, first, last, skipped, args.public)
    print(summary.read_text(encoding="utf-8"))
    print(f"written: {out} ({daily.height} daily rows, {len(skipped)} day(s) skipped)")
    return 0 if daily.height else 1


def price_loader(lake: str, market, from_atlas: bool, ids: dict | None = None):
    """(zone, day) -> current silver price frame, or None when there is no pointer or the file's bytes
    do not match the pointer's hash (never read a file Atlas did not commit). Pointers come from
    Atlas (ATLAS_URL; partitions written by Atlas workers) or from the local runner's pointer files."""
    import os
    from pathlib import Path

    import polars as pl

    from atlas_pipelines.core.hashing import sha256_file
    from atlas_pipelines.core.manifest import read_pointer

    if from_atlas:
        from atlas_pipelines.worker import AtlasClient, urllib_send
        idx = {(p["asset_key"], p["partition_key"]): p
               for p in atlas_pointers(AtlasClient(urllib_send(os.environ.get("ATLAS_URL", "http://127.0.0.1:8080"))))}
        pointer = lambda asset, d: idx.get((asset, d.isoformat()))  # noqa: E731
    else:
        pointer = lambda asset, d: read_pointer(lake, asset, d.isoformat())  # noqa: E731
    cache: dict = {}

    def load(zone, d):
        if (zone, d) in cache:
            return cache[(zone, d)]
        p = pointer(f"silver.power_prices__{market.id}_{zone.lower()}", d)
        df = None
        if p:
            f = Path(lake) / p["uri"]
            if f.is_file() and sha256_file(f) == p["content_hash"]:
                df = pl.read_parquet(f)
                if ids is not None:
                    ids[d.isoformat()] = p["content_hash"]
        cache[(zone, d)] = df
        return df

    return load


def sim_c7_command(args, lake: str, market) -> int:
    """C7: oracle cross-check on a sample of days, or solver measurements over every day in range."""
    from datetime import date, timedelta
    from pathlib import Path

    from atlas_pipelines.defs.sim_entsoe import representative_specs
    from atlas_pipelines.sim import crosscheck, measure
    from atlas_pipelines.sim.battery import SpecError, load_spec

    zones = [args.zone] if args.zone else list(market.zones)
    if any(z not in market.zones for z in zones):
        print(f"unknown zone {args.zone!r}; {market.id} has {market.zones}")
        return 2
    try:
        specs = [load_spec(Path(args.spec))] if args.spec else representative_specs()
    except SpecError as e:
        print(f"spec error: {e}")
        return 2
    first, last = date.fromisoformat(args.date_from), date.fromisoformat(args.date_to)
    load = price_loader(lake, market, args.from_atlas)
    # A day counts as available when its current silver file loads (pointer present, hash matches).
    days = {z: [first + timedelta(days=i) for i in range((last - first).days + 1)
                if load(z, first + timedelta(days=i)) is not None] for z in zones}
    source = "Atlas current pointers" if args.from_atlas else "local runner pointers"
    rng = f"{first} to {last}; days available: " + ", ".join(f"{z} {len(days[z])}" for z in zones)
    print(rng)
    if args.action == "measure":
        df = measure.measure(zones, days, load, specs)
        out = Path(args.out or Path("reports") / "measurements" / f"c7_{first}_{last}")
        out.mkdir(parents=True, exist_ok=True)
        if df.height:
            df.write_parquet(out / "solves.parquet")
        summ = measure.summary(df)
        print(f"machine: {measure.machine()}; source: {source}")
        if summ.height:
            summ.write_csv(out / "summary.csv")
        for r in summ.iter_rows(named=True):   # plain text: the Windows console can't print polars' box table
            print(f"{r['zone']} {r['resolution']}: {r['days']} days {r['first']}..{r['last']}, {r['solves']} solves, "
                  f"{r['solves_per_s']:.0f}/s, p50 {r['p50_ms']:.1f} ms, p95 {r['p95_ms']:.1f} ms, "
                  f"MILP share {r['milp_share']:.2%}, not optimal {r['not_optimal']}")
        print(f"written: {out}")
        return 0 if df.height else 1
    df = crosscheck.run(zones, days, load, specs, args.per_zone)
    out = Path(args.out or Path("reports") / "crosscheck" / f"c7_{first}_{last}")
    summary = crosscheck.write(out, df, {"step": crosscheck.STEP_MWH, "tol": crosscheck.TOL_EUR, "source": source,
                                         "range": rng, "machine": measure.machine()})
    print(summary.read_text(encoding="utf-8"))
    if df.is_empty():
        return 1
    return 0 if df["agrees"].all() else 4


def internal_report_command(args, lake: str) -> int:
    """C8: copy gold.report_cross_market__entsoe (current pointer, bytes hash-checked) to
    <out-dir>/<yyyy-mm>-cross-market.md. The file is internal; this never makes it public."""
    import os
    import shutil
    from pathlib import Path

    from atlas_pipelines.core.hashing import sha256_file
    from atlas_pipelines.core.manifest import read_pointer
    from atlas_pipelines.defs.sim_report import DATASET

    asset = f"gold.{DATASET}"
    if args.from_atlas:
        from atlas_pipelines.worker import AtlasClient, urllib_send
        idx = {(p["asset_key"], p["partition_key"]): p
               for p in atlas_pointers(AtlasClient(urllib_send(os.environ.get("ATLAS_URL", "http://127.0.0.1:8080"))))}
        pointer = lambda key: idx.get((asset, key))  # noqa: E731
    else:
        pointer = lambda key: read_pointer(lake, asset, key)  # noqa: E731
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    bad = 0
    for month in args.month:
        p = pointer(f"{month}-01")
        src = Path(lake) / p["uri"] if p else None
        if not p or not src.is_file() or sha256_file(src) != p["content_hash"]:
            print(f"{month}: no current report (or its bytes do not match the pointer)")
            bad += 1
            continue
        dst = out_dir / f"{month}-cross-market.md"
        shutil.copyfile(src, dst)
        print(f"{month}: {dst} ({p['content_hash'][:19]}...)")
    return 1 if bad else 0


def fetch_fixture_openmeteo_run(args, registry) -> int:
    """D1: one Open-Meteo Single Runs response (ECMWF IFS, one init time, one point) saved unchanged.

    Run by the owner (network). Never overwrites; writes a .meta.json with the URL, status,
    fetch time and SHA-256, like the other fixture commands.
    """
    from datetime import datetime, timezone
    from pathlib import Path

    from atlas_pipelines.core.hashing import sha256_bytes
    from atlas_pipelines.core.http import RateLimiter, http_get
    from atlas_pipelines.core.limits import load_limit
    from atlas_pipelines.core.markets import iso_utc
    from atlas_pipelines.sources.openmeteo import archive, runs

    locations = {l.id: l for l in archive.load_locations(config.REPO_ROOT / "config" / "locations" / "openmeteo.yaml", registry)}
    if args.location not in locations or not args.run:
        print(f"--location (one of {sorted(locations)}) and --run (UTC init, e.g. 2026-11-17T00:00) are required")
        return 2
    loc = locations[args.location]
    try:
        run_init = datetime.fromisoformat(args.run).replace(tzinfo=timezone.utc)
        params = runs.request_params(loc, run_init)
    except ValueError as e:
        print(f"bad --run: {e}")
        return 2
    out_dir = Path(args.out) / "openmeteo"
    stem = runs.fixture_stem(loc, run_init)
    body_path, meta_path = out_dir / f"{stem}.json", out_dir / f"{stem}.meta.json"
    if body_path.exists() or meta_path.exists():
        print(f"refusing to overwrite {body_path}")
        return 1
    limiter = RateLimiter(load_limit("openmeteo", config.REPO_ROOT / "config" / "limits").rpm)
    res = http_get(runs.BASE_URL, params, limiter=limiter)
    print(f"{res.url_redacted} -> {res.status} {res.outcome} {res.error_class or ''}")
    if res.outcome == "unknown":
        print(f"not saved: {res.detail}")
        return 1
    out_dir.mkdir(parents=True, exist_ok=True)
    body_path.write_bytes(res.body)
    meta = {"source": "openmeteo_single_runs", "location_id": loc.id, "run_init_utc": params["run"],
            "model": runs.MODEL, "point": {"latitude": loc.latitude, "longitude": loc.longitude, "label": loc.label},
            "url": res.url_redacted, "http_status": res.status, "outcome": res.outcome,
            "fetched_at": iso_utc(datetime.now(timezone.utc)), "sha256": sha256_bytes(res.body), "bytes": len(res.body)}
    meta_path.write_text(json.dumps(meta, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(f"saved {body_path} ({len(res.body)} bytes)")
    return 0 if res.outcome == "succeeded" else 1


def forecast_command(args, lake: str, registry) -> int:
    """Phase D backtest: walk-forward folds for one zone; writes parquet tables + summary.md (internal)."""
    from datetime import date
    from pathlib import Path

    from atlas_pipelines.defs.sim_entsoe import representative_specs
    from atlas_pipelines.forecast import base, walkforward
    from atlas_pipelines.forecast.folds import make_folds
    from atlas_pipelines.forecast.lakeio import LakeReader, atlas_index

    market = registry["entsoe"]
    if args.zone not in market.zones:
        print(f"unknown zone {args.zone!r}; {market.zones}")
        return 2
    if args.action == "rolling":
        return rolling_command(args, lake, market)
    if not (args.date_from and args.date_to):
        print("backtest needs --from and --to")
        return 2
    from atlas_pipelines.forecast.models.lear import LEAR
    from atlas_pipelines.forecast.models.lgbm_q import LGBMQuantile

    from atlas_pipelines.forecast.models.cqr import CQR

    seeds = [int(x) for x in args.seeds.split(",") if x.strip()]
    plain = [*base.naive_models(), LEAR(), *(LGBMQuantile(seed=s) for s in seeds)]
    calibrated = [CQR(LEAR(), args.calibration_days), *(CQR(LGBMQuantile(seed=s), args.calibration_days) for s in seeds)]
    known = {m.model_id: m for m in [*plain, *calibrated]}
    wanted = []
    for name in (x.strip() for x in args.models.split(",") if x.strip()):
        if name == "naive":
            wanted += [k for k in known if k.startswith("naive_")]
        elif name == "lgbm":
            wanted += [k for k in known if k.startswith("lgbm_q_s") and not k.endswith("_cqr")]
        elif name == "cqr":
            wanted += [k for k in known if k.endswith("_cqr")]
        else:
            wanted.append(name)
    if any(w not in known for w in wanted):
        print(f"unknown model(s) {[w for w in wanted if w not in known]}; known: {sorted(known)}")
        return 2
    specs = representative_specs()
    reader = LakeReader(lake, market, args.zone, atlas_index() if args.from_atlas else None)
    folds = make_folds(date.fromisoformat(args.date_from), date.fromisoformat(args.date_to), args.folds)
    dispatch = tuple(x.strip() for x in args.dispatch.split(",") if x.strip())
    if any(d not in ("median", "iqr") for d in dispatch):
        print("--dispatch: median and/or iqr")
        return 2
    results = [walkforward.run_fold([known[w] for w in wanted], f, reader.day_data, specs, market, args.zone,
                                    train_days=args.train_days, retrain_every=args.retrain_every, dispatch=dispatch)
               for f in folds]
    import polars as pl
    res = walkforward.BacktestResult(*(pl.concat([getattr(r, k) for r in results if not getattr(r, k).is_empty()],
                                                 how="diagonal_relaxed") if any(not getattr(r, k).is_empty() for r in results)
                                       else pl.DataFrame() for k in ("forecasts", "eval_daily", "sim_daily")),
                                     [s for r in results for s in r.skipped])
    card = walkforward.scorecard(res, {s.spec_id: s.power_mw for s in specs}, args.reference)
    out = Path(args.out or Path("reports") / "forecast" / "backtests" / f"{args.zone}_{args.date_from}_{args.date_to}")
    out.mkdir(parents=True, exist_ok=True)
    for name, df in (("forecasts", res.forecasts), ("eval_daily", res.eval_daily), ("sim_daily", res.sim_daily),
                     ("scorecard", card)):
        if not df.is_empty():
            df.write_parquet(out / f"{name}.parquet")
    cols = ["fold", "model_id", "days", "capture_1h", "capture_2h", "capture_4h", "uplift_eur_mw_yr_2h", "mae", "rmse",
            "mae_top10", "crps", "coverage50", "coverage90", "rank_corr", "dm_mae_p_better", "dm_money_p_better"]
    lines = [f"# Backtest {args.zone} {args.date_from}..{args.date_to} ({len(folds)} fold(s))", "",
             "**Internal: not for distribution (ENTSO-E-derived).** Decide on the forecast median, settle at actual "
             f"prices (Phase C harness); capture = realistic / perfect foresight; DM p-values vs {args.reference} "
             "(one-sided, model better). Inputs with availability status 'assumed' are backtest assumptions (ADR-D01).", "",
             "| " + " | ".join(cols) + " |", "|" + "---|" * len(cols)]
    for r in card.iter_rows(named=True):
        cells = []
        for c in cols:
            v = r.get(c)
            cells.append("-" if v is None else (f"{v:.3f}" if isinstance(v, float) else str(v)))
        lines.append("| " + " | ".join(cells) + " |")
    seeded = card.filter(pl.col("model_id").str.starts_with("lgbm_q_s")) if not card.is_empty() else card
    if seeded.height > 1:
        for fold, g in seeded.group_by("fold"):
            lines += ["", f"Seed spread {fold[0]} (lgbm_q, {g.height} seeds): capture_2h mean {g['capture_2h'].mean():.3f} "
                          f"sd {g['capture_2h'].std():.4f}; MAE mean {g['mae'].mean():.3f} sd {g['mae'].std():.4f}"]
    lines += ["", f"## Skipped ({len(res.skipped)})", ""] + [f"- {x}" for x in res.skipped[:40]]
    (out / "summary.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("\n".join(lines))
    print(f"written: {out}")
    return 0 if not card.is_empty() else 1


def rolling_command(args, lake: str, market) -> int:
    """D7: re-run a backtest's model medians with rolling 48 h planning vs the daily 50% reset (internal)."""
    from datetime import timedelta
    from pathlib import Path

    import polars as pl

    from atlas_pipelines.defs.sim_entsoe import representative_specs
    from atlas_pipelines.forecast.lakeio import LakeReader, atlas_index
    from atlas_pipelines.forecast.rolling import next_day_from, run_rolling

    if not args.backtest:
        print("rolling needs --backtest <folder with forecasts.parquet and sim_daily.parquet>")
        return 2
    bt = Path(args.backtest)
    fc = pl.read_parquet(bt / "forecasts.parquet").filter(pl.col("zone") == args.zone)
    daily = pl.read_parquet(bt / "sim_daily.parquet")
    reader = LakeReader(lake, market, args.zone, atlas_index() if args.from_atlas else None)

    def actual(d):
        got = reader.prices(d)
        return got[0].sort("interval_start_utc") if got else None

    days = sorted(fc["delivery_date"].unique().to_list())
    specs = representative_specs()
    rows = []
    models = sorted(m for m in fc["model_id"].unique().to_list() if "+" not in m)
    for spec in specs:
        def actual_prices(d):
            a = actual(d)
            return None if a is None else a["price"].to_numpy()

        perfect = run_rolling(days, actual, actual_prices, lambda d: actual_prices(d + timedelta(days=1)), spec)
        perfect_daily = daily.filter((pl.col("foresight") == "perfect") & (pl.col("spec_id") == spec.spec_id)).unique(subset=["local_date"])
        rows.append({"model_id": "perfect", "spec_id": spec.spec_id, "daily_reset": float(perfect_daily["revenue"].sum()),
                     "rolling": float(perfect["revenue"].sum()), "days": perfect.filter(pl.col("status") == "ok").height})
        for mid in models:
            mf = fc.filter(pl.col("model_id") == mid)
            by_day = {d: g.sort("interval_start_utc") for (d,), g in mf.partition_by("delivery_date", as_dict=True).items()}

            def decide(d, by_day=by_day):
                g = by_day.get(d)
                return g["q50"].to_numpy() if g is not None else None

            def decide_next(d, by_day=by_day):
                g, a = by_day.get(d), actual(d + timedelta(days=1))
                if g is None or a is None:
                    return None
                ts = g["interval_start_utc"].to_list()
                minutes = int((ts[1] - ts[0]).total_seconds() // 60)    # the forecast's own resolution
                frame = g.select("interval_start_utc", pl.col("q50").alias("price")).with_columns(
                    pl.lit(minutes).cast(pl.Int16).alias("interval_minutes"))
                return next_day_from(frame, a, market.tz)

            roll = run_rolling(days, actual, decide, decide_next, spec)
            dr = daily.filter((pl.col("foresight") == f"model:{mid}") & (pl.col("spec_id") == spec.spec_id)).unique(subset=["local_date"])
            ok = roll.filter(pl.col("status") == "ok")
            rows.append({"model_id": mid, "spec_id": spec.spec_id, "daily_reset": float(dr["revenue"].sum()),
                         "rolling": float(ok["revenue"].sum()), "days": ok.height})
    out = pl.DataFrame(rows).with_columns(((pl.col("rolling") / pl.col("daily_reset") - 1)).alias("rolling_uplift"))
    perf = {r["spec_id"]: r for r in out.filter(pl.col("model_id") == "perfect").iter_rows(named=True)}
    out = out.with_columns(
        pl.struct("spec_id", "daily_reset").map_elements(lambda r: r["daily_reset"] / perf[r["spec_id"]]["daily_reset"], return_dtype=pl.Float64).alias("capture_daily"),
        pl.struct("spec_id", "rolling").map_elements(lambda r: r["rolling"] / perf[r["spec_id"]]["daily_reset"], return_dtype=pl.Float64).alias("capture_rolling"))
    dest = bt / "rolling"
    dest.mkdir(exist_ok=True)
    out.write_parquet(dest / "rolling.parquet")
    lines = [f"# Rolling 48 h vs daily reset, {args.zone}, backtest {bt.name}", "",
             "**Internal: not for distribution (ENTSO-E-derived).** Rolling: plan D and D+1 at as_of (D+1 = the D forecast "
             "placed on D+1's clock times), execute D, carry SoC; terminal SoC 50% (owner Q4). Capture is relative to "
             "perfect foresight WITH the daily reset, so rolling can exceed 100% for perfect foresight.", "",
             "| model | spec | days | daily reset EUR | rolling EUR | rolling vs daily | capture daily | capture rolling |",
             "|---|---|---|---|---|---|---|---|"]
    for r in out.sort("spec_id", "model_id").iter_rows(named=True):
        lines.append(f"| {r['model_id']} | {r['spec_id']} | {r['days']} | {r['daily_reset']:,.0f} | {r['rolling']:,.0f} | "
                     f"{r['rolling_uplift']:+.1%} | {r['capture_daily']:.1%} | {r['capture_rolling']:.1%} |")
    (dest / "summary.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("\n".join(lines))
    return 0
