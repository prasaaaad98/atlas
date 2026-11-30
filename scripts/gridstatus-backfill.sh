#!/usr/bin/env bash
# Owner-run staged hosted DA backfill; all fetches require the persisted budget.
# Calls the existing durable backfill driver. A failed stage stops the sequence.
set -euo pipefail
cd "$(dirname "$0")/.."
stage="${1:-pilot}"
if [ -n "${BACKFILL:-}" ]; then
  echo 'Resume an individual stage with scripts/atlas-backfill.sh, not this multi-stage wrapper.' >&2
  exit 2
fi
run_stage() {
  # Offline days need no source requests; fill the scheduler window without
  # launching hundreds of Python processes on the owner's laptop.
  local runs=64 workers=2
  if [ "$5" = month ]; then runs=2; workers=1; fi
  REBUILD_CATALOG=0 PIPELINE="$1" PREFIXES="$2" FROM="$3" TO="$4" GRAIN="$5" MAX_RUNS="$runs" WORKERS="$workers" \
    bash scripts/atlas-backfill.sh
}
offline_history() {
  run_stage prices_gridstatus_daily silver.power_prices__ercot,silver.power_prices__pjm 2022-01-01 2026-11-29 day
  run_stage sim_gridstatus_daily gold.sim_daily__ercot,gold.sim_daily__pjm,gold.sim_dispatch__ercot,gold.sim_dispatch__pjm 2022-01-01 2026-11-29 day
  "$PY" scripts/gridstatus_audit.py --from 2022-01-01 --to 2026-11-29
}
PY=${PY:-pipelines/.venv/Scripts/python.exe}
[ -x "$PY" ] || PY=pipelines/.venv/bin/python
case "$stage" in
  pilot)
    run_stage prices_gridstatus_monthly bronze.gridstatus,silver.gridstatus_price_month 2026-11-01 2026-11-01 month
    run_stage prices_gridstatus_daily silver.power_prices__ercot,silver.power_prices__pjm 2026-11-23 2026-11-29 day
    run_stage sim_gridstatus_daily gold.sim_daily__ercot,gold.sim_daily__pjm,gold.sim_dispatch__ercot,gold.sim_dispatch__pjm 2026-11-23 2026-11-29 day
    ;;
  history)
    # November is deliberately excluded: pilot fetched it through the frozen cutoff.
    run_stage prices_gridstatus_monthly bronze.gridstatus,silver.gridstatus_price_month 2022-01-01 2022-01-01 month
    run_stage prices_gridstatus_monthly bronze.gridstatus,silver.gridstatus_price_month 2022-02-01 2022-12-01 month
    run_stage prices_gridstatus_monthly bronze.gridstatus,silver.gridstatus_price_month 2023-01-01 2026-10-01 month
    offline_history
    ;;
  history-rest)
    # Use only after the January + remainder-of-2022 stages have succeeded.
    run_stage prices_gridstatus_monthly bronze.gridstatus,silver.gridstatus_price_month 2023-01-01 2026-10-01 month
    offline_history
    ;;
  offline) offline_history ;;
  *) echo 'usage: bash scripts/gridstatus-backfill.sh pilot|history|history-rest|offline' >&2; exit 2 ;;
esac
"$PY" -m atlas_pipelines --lake-root "${LAKE_ROOT:-lake}" catalog --from-atlas
