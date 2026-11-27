#!/usr/bin/env bash
# Slice C3 demo: perfect-foresight battery runs as Atlas assets, a month backfilled with workers
# killed mid-run, on real ENTSO-E answers.
#
#   1. Its own database (atlas_demo_c3) and lake (bin/demo-c3); the real ones are not touched.
#   2. A local fake ENTSO-E serves October 2026's real day-ahead answers from the real lake's bronze,
#      unchanged (FAKE_ENTSOE_LAKE); prices_entsoe_daily is backfilled for October into the demo lake.
#   3. sim_entsoe_daily (1h/2h/4h) is backfilled for October with 3 workers; one worker is
#      killed (kill -9) twice while tasks run. Lost attempts are re-run (at-least-once execution);
#      each partition ends with one current, fenced materialization.
#   4. Prints DE_LU's daily 2h revenue, the month sum and annualised value per spec, every attempt's
#      outcome, and checks every current pointer's file hash and that gold equals an in-process
#      recompute from the same silver bytes.
# Needs: make up; the control plane on :8080 may keep running (this uses :18081). No network.
# Who calls it: make demo-c3. Data use: ENTSO-E-derived, internal research only.
set -euo pipefail

PY=${PY:-pipelines/.venv/Scripts/python.exe}
[ -x "$PY" ] || PY=pipelines/.venv/bin/python
PORT=${PORT:-18081}
FAKE=18098
export ATLAS_URL="http://127.0.0.1:$PORT" ATLAS_ADDR="127.0.0.1:$PORT"
export ATLAS_REAPER_INTERVAL=1s ATLAS_SCHEDULER_INTERVAL=1s
export ATLAS_ENTSOE_BASE_URL="http://127.0.0.1:$FAKE/api" ATLAS_ECB_BASE_URL="http://127.0.0.1:$FAKE/ecb"
export ENTSOE_TOKEN="demo-not-a-real-token"   # the fake only checks that one is sent
export PYTHONUNBUFFERED=1
source "$(dirname "$0")/lib/demo-db.sh" c3   # its own database, never the real one
REAL_LAKE=${REAL_LAKE:-lake}
LAKE=bin/demo-c3
rm -rf "$LAKE" && mkdir -p "$LAKE"
ATLAS="$PY -m atlas_pipelines --lake-root $LAKE"
FROM=${FROM:-2026-10-01}; TO=${TO:-2026-10-31}

FAKE_ENTSOE_LAKE="$REAL_LAKE" "$PY" scripts/fake_entsoe.py $FAKE 2> "$LAKE/fake.log" &
FAKEPID=$!
sleep 1
kill -0 "$FAKEPID" 2>/dev/null || { echo "fake ENTSO-E exited at start:"; tail -5 "$LAKE/fake.log"; exit 1; }
BIN="$LAKE/atlas$(go env GOEXE)"
go build -o "$BIN" ./cmd/atlas
"$BIN" > "$LAKE/atlas.log" 2>&1 &
SERVER=$!
W=()
trap 'kill "${W[@]}" $SERVER $FAKEPID 2>/dev/null || true' EXIT
for _ in $(seq 50); do curl -sf "$ATLAS_URL/healthz" >/dev/null && break; sleep 0.2; done
$ATLAS limits sync | sed 's/ {.*//'
$ATLAS register prices_entsoe_daily
$ATLAS register sim_entsoe_daily
start_worker() { $ATLAS worker --worker-id "w$1" --lease-seconds 10 > "$LAKE/w$1.log" 2>&1 & W[$1]=$!; }
for w in 1 2 3; do start_worker $w; done
sleep 3
for w in 1 2 3; do kill -0 "${W[$w]}" 2>/dev/null || { echo "worker w$w exited at start:"; tail -3 "$LAKE/w$w.log"; exit 1; }; done

wait_backfill() {  # $1 = backfill id
  for _ in $(seq 900); do
    s=$($ATLAS backfill-status "$1" | "$PY" -c 'import json,sys; b=json.load(sys.stdin); print(b["status"])')
    [ "$s" = "SUCCEEDED" ] && return 0; sleep 1
  done; echo "backfill $1 did not finish"; return 1
}

echo "== 1. prices for $FROM..$TO from the real saved answers (fake ENTSO-E)"
BF=$($ATLAS backfill prices_entsoe_daily --from "$FROM" --to "$TO" --max-concurrent 4 | sed -n 's/.*id=\([0-9a-f-]*\).*/\1/p')
wait_backfill "$BF"
$ATLAS backfill-status "$BF" | grep -E '"Succeeded"|"Failed"' | tr -d ' ,' | paste -sd' '

echo "== 2. battery runs (perfect + persistence + weekday_lag7) for $FROM..$TO; worker w1 killed twice mid-run"
BF=$($ATLAS backfill sim_entsoe_daily --from "$FROM" --to "$TO" --max-concurrent 6 | sed -n 's/.*id=\([0-9a-f-]*\).*/\1/p')
for k in 1 2; do sleep 2; kill -9 "${W[1]}" 2>/dev/null && echo "killed w1 (kill -9)"; sleep 1; start_worker 1; done
wait_backfill "$BF"
$ATLAS backfill-status "$BF" | grep -E '"Succeeded"|"Failed"' | tr -d ' ,' | paste -sd' '
$PSQL -c "SELECT a.worker_id, a.status, a.outcome, count(*) FROM task_attempts a JOIN workflow_runs r ON r.id=a.run_id
          WHERE r.pipeline_name='sim_entsoe_daily' GROUP BY 1,2,3 ORDER BY 1,2"

echo "== 3. results, integrity and recompute"
"$PY" scripts/demo_c3_report.py "$LAKE" "$FROM" "$TO"
if [ "${1:-}" = "c4" ]; then
  echo "== 4. realistic mode (C4): decide on a forecast known at gate closure, paid at actual prices"
  "$PY" scripts/demo_c4_report.py "$LAKE" "$FROM" "$TO"
fi
if [ "${1:-}" = "c5" ] || [ "${1:-}" = "c8" ]; then
  echo "== 5. index (C5): ECB rates (saved real answer) and the October index per zone, spec and band"
  $ATLAS register fx_ecb_monthly
  $ATLAS register index_entsoe_monthly
  BF=$($ATLAS backfill fx_ecb_monthly --from 2026-10-01 --to 2026-10-01 | sed -n 's/.*id=\([0-9a-f-]*\).*/\1/p'); wait_backfill "$BF"
  BF=$($ATLAS backfill index_entsoe_monthly --from 2026-10-01 --to 2026-10-01 | sed -n 's/.*id=\([0-9a-f-]*\).*/\1/p'); wait_backfill "$BF"
  "$PY" scripts/demo_c5_report.py "$LAKE" 2026-10-01
fi
if [ "${1:-}" = "c8" ]; then
  echo "== 6. monthly internal report (C8): spreads for October, then the report from gold tables only"
  $ATLAS register spread_index_entsoe_daily
  $ATLAS register report_entsoe_monthly
  BF=$($ATLAS backfill spread_index_entsoe_daily --from "$FROM" --to "$TO" --max-concurrent 4 | sed -n 's/.*id=\([0-9a-f-]*\).*/\1/p'); wait_backfill "$BF"
  BF=$($ATLAS backfill report_entsoe_monthly --from 2026-10-01 --to 2026-10-01 --grain month | sed -n 's/.*id=\([0-9a-f-]*\).*/\1/p'); wait_backfill "$BF"
  $ATLAS internal-report --month 2026-10 --from-atlas --out-dir reports/internal/demo-c8
  echo "-- re-run the report: same bytes, new attempt (both pointers' hashes):"
  BF=$($ATLAS backfill report_entsoe_monthly --from 2026-10-01 --to 2026-10-01 --grain month | sed -n 's/.*id=\([0-9a-f-]*\).*/\1/p'); wait_backfill "$BF"
  $PSQL -At -c "SELECT m.content_hash, m.uri FROM materializations m WHERE m.asset_key='gold.report_cross_market__entsoe' ORDER BY m.created_at"
  echo "-- the report:"; cat reports/internal/demo-c8/2026-10-cross-market.md
fi
