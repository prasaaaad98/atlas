#!/usr/bin/env bash
# Local worker supervisor for the persisted US schedules. Existing Atlas/Postgres
# must be healthy. Does not reset request budgets or rewrite schedule cursors.
set -uo pipefail
PY=${PY:-pipelines/.venv/Scripts/python.exe}
[ -x "$PY" ] || PY=pipelines/.venv/bin/python
export ATLAS_URL=${ATLAS_URL:-http://127.0.0.1:8080}
export PYTHONUNBUFFERED=1
export POLARS_MAX_THREADS=${POLARS_MAX_THREADS:-2}
export OMP_NUM_THREADS=${OMP_NUM_THREADS:-1}
export OPENBLAS_NUM_THREADS=${OPENBLAS_NUM_THREADS:-1}
LOGS=${LOGS:-lake/_logs/gridstatus-live}
WORKER_SCRIPT=${WORKER_SCRIPT:-scripts/gridstatus_live_worker.py}
mkdir -p "$LOGS"
WORKER=
trap 'kill $WORKER 2>/dev/null || true; exit 0' INT TERM
while true; do
  if curl -sf --max-time 5 "$ATLAS_URL/healthz" >/dev/null; then
    "$PY" "$WORKER_SCRIPT" >> "$LOGS/worker.log" 2>&1 &
    WORKER=$!
    echo "running: schedule worker pid $WORKER; logs $LOGS/worker.log"
    wait "$WORKER"
  fi
  echo 'worker/control plane unavailable; retrying in 15 seconds'
  sleep 15
done
