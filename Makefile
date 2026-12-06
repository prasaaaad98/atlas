# OWNERSHIP: assisted
#
# One-word commands for everything you run often. Each target is a thin wrapper
# so you can read exactly what it does.

COMPOSE      := docker compose -f deploy/compose/docker-compose.yml
DATABASE_URL ?= postgres://atlas:atlas@localhost:5432/atlas?sslmode=disable
# Override only when local non-package directories prevent recursive enumeration.
GO_PACKAGES ?= ./...


# Git Bash on Windows rewrites arguments like /migrations into Windows paths before
# Docker sees them; this turns that off (no effect on Linux/CI).
export MSYS_NO_PATHCONV := 1

# golang-migrate runs from its Docker image, so it adds no Go dependency.
# host.docker.internal lets the container reach the Postgres port published on your machine.
# Demos migrate their own database (atlas_demo_<name>, scripts/lib/demo-db.sh).
MIGRATE_DB ?= atlas
MIGRATE := docker run --rm -v "$(CURDIR)/migrations:/migrations" migrate/migrate:v4.18.3 \
	-path=/migrations -database "postgres://atlas:atlas@host.docker.internal:5432/$(MIGRATE_DB)?sslmode=disable"

.PHONY: up down reset migrate migrate-down psql build test test-race vet fmt demo-a0 	pipelines-venv pipelines-test pipelines-run lake-catalog demo-b0 fixture-openmeteo \
	demo-b1 fixture-entsoe-a01 fixture-entsoe-fundamentals ingest-entsoe demo-a2 demo-a3 demo-a4 demo-a5 demo-a6 demo-a7 demo-a8 demo-a9 load-throughput load-dispatch demo-b7 b7-backfill b7-schedule fault fixture-eia calendar demo-b4e demo-e1 demo-e2 demo-e3 demo-e4 demo-e5 demo-e6 e6-backfill e6-schedule demo-e7 gold-eia e7-charts demo-b6 demo-b4ab demo-b10 fixture-entsoe-balancing demo-b4c ingest-entsoe-balancing gold-entsoe entsoe-schedule ingest-entsoe-fundamentals ingest-eia ingest-eia-gas ingest-eia-storage

# Python: use the project venv if it exists (`make pipelines-venv`), else `python` on PATH.
VENV_PY := $(firstword $(wildcard pipelines/.venv/Scripts/python.exe pipelines/.venv/bin/python))
PY      ?= $(if $(VENV_PY),$(VENV_PY),python)
ATLAS   := $(PY) -m atlas_pipelines

up:            ## start Postgres and wait until it is healthy
	$(COMPOSE) up -d --wait

down:          ## stop containers, keep data
	$(COMPOSE) down

reset:         ## stop containers and DELETE local database data
	$(COMPOSE) down -v

migrate:       ## apply all pending migrations
	$(MIGRATE) up

migrate-down:  ## roll back the most recent migration
	$(MIGRATE) down 1

psql:          ## open a SQL shell inside the Postgres container
	$(COMPOSE) exec postgres psql -U atlas -d atlas

build:
	go build -o bin/atlas ./cmd/atlas

test:          ## unit + integration tests
	go test $(GO_PACKAGES)

# The race detector needs cgo. On Windows that means gcc on PATH (WinLibs via
# `winget install BrechtSanders.WinLibs.POSIX.UCRT`); cgo is forced on here
# because Go silently disables it when it can't find a compiler.
test-race: export CGO_ENABLED = 1
test-race:     ## tests with the race detector (needs a C compiler)
	go test -race $(GO_PACKAGES)

vet:
	go vet ./...

fmt:
	gofmt -l -w .

run:           ## run the control plane against the compose database (make up && make migrate first)
	go run ./cmd/atlas

demo-a1:       ## kill atlas right after a 201, restart, show the run survived (needs make up)
	ATLAS_REQUIRE_DB=1 go test -count=1 -v -run TestKillAfterAck ./tests/integration

demo-a0:       ## state machine trace: lease lapses, retry succeeds, stale completion rejected
	go test ./internal/domain -run Example -v

demo-a2:       ## real control plane + two Python workers: claim order, attempts, stale report rejected (needs make up, make migrate)
	bash scripts/demo-a2.sh

demo-a3:       ## kill -9 a worker mid-task: reaper re-queues, new worker resumes from the checkpoint (needs make up, make migrate)
	bash scripts/demo-a3.sh

demo-a4:       ## retries: flaky task succeeds on attempt 3 after jittered backoff; auth failure never retried (needs make up, make migrate)
	bash scripts/demo-a4.sh

demo-a5:       ## DAG with a killed worker, cancel a running run, concurrency-1 limit key (needs make up, make migrate)
	bash scripts/demo-a5.sh

demo-a6:       ## catchup schedule across a control-plane kill -9; bounded backfill with a live run (needs make up, make migrate)
	bash scripts/demo-a6.sh

demo-a7:       ## EDF claim order, at-risk before miss, late policy cancel + fallback (needs make up, make migrate)
	bash scripts/demo-a7.sh

demo-a8:       ## check-gated current pointer, failed re-run keeps old version, freshness late then fresh (needs make up, make migrate)
	bash scripts/demo-a8.sh

demo-a9:       ## metrics, run timeline and freshness pages with long-polling workers (needs make up, make migrate)
	bash scripts/demo-a9.sh

LOAD_URL ?= http://127.0.0.1:8080
# :8080 is the real control plane while `make b7-schedule` runs (the 14-day record); load runs
# would add thousands of runs to it. Point LOAD_URL at a control plane on a scratch database,
# or pass LOAD_ALLOW_REAL=1 to load the real one on purpose.
load-guard:
	@case "$(LOAD_URL)" in *:8080*) [ "$(LOAD_ALLOW_REAL)" = 1 ] || { echo "LOAD_URL=$(LOAD_URL) is the real control plane; use a scratch one or LOAD_ALLOW_REAL=1"; exit 1; } ;; esac

load-throughput: load-guard ## measure: 20 workers x 1,000 tasks against $(LOAD_URL) (start it with make run)
	go run ./cmd/atlas-load -url $(LOAD_URL) -scenario throughput -runs 100 -tasks 10 -workers 20

load-dispatch: load-guard ## measure: submit-to-claim latency, polling 1 s vs long-poll NOTIFY, against $(LOAD_URL)
	go run ./cmd/atlas-load -url $(LOAD_URL) -scenario dispatch -mode poll -poll 1s -n 200 -workers 4
	go run ./cmd/atlas-load -url $(LOAD_URL) -scenario dispatch -mode notify -n 200 -workers 4

demo-b7:       ## offline: real ENTSO-E files through Atlas + workers (kill -9, deadline miss), gold spreads, catalog from Atlas
	bash scripts/demo-b7.sh

b7-backfill:   ## OWNER-RUN (network, ENTSOE_TOKEN): ENTSO-E history FROM..TO through Atlas (CHAOS=1 kills workers)
	bash scripts/b7-backfill.sh

demo-e6:       ## offline: re-fetch once per delay, month grain, month backfill (Go + Postgres), EIA schedule config
	go test -count=1 -v -run 'TestRefetchSubmitsEachOldPartitionOncePerDelay|TestMonthGrainSchedule|TestMonthBackfillStepsByMonth|TestMonthPartitionFor|TestRefetchPartitionWaits' ./internal/...
	$(PY) -m pytest -v -c pipelines/pyproject.toml pipelines/tests/unit/test_eia_schedules.py

EIA_BF_PIPELINE ?= eia930_region_daily
e6-backfill: up migrate ## OWNER-RUN (network, EIA_API_KEY): EIA history through Atlas (EIA_BF_PIPELINE, FROM, TO, GRAIN, CHAOS=1, BACKFILL=<id> resumes)
	PIPELINE=$(EIA_BF_PIPELINE) PREFIXES=bronze.eia,silver.demand__us_ba,silver.interchange__us_ba,silver.generation__us_ba,silver.fuel_carbon_prices__henry_hub,silver.storage_capacity__us_ba bash scripts/atlas-backfill.sh

e6-schedule: up migrate ## OWNER-RUN: register the EIA pipelines and apply config/schedules/eia.yaml to a running control plane
	$(ATLAS) limits sync
	$(ATLAS) schedules apply config/schedules/eia.yaml

b7-schedule:   ## OWNER-RUN: leave running; daily 12:00 Brussels fetch of the next delivery day + uptime record
	bash scripts/b7-schedule.sh

fixture-eia:   ## OWNER-RUN (network, EIA_API_KEY in .env): EIA reachability, key placement, route discovery, raw fixtures (E0)
	$(PY) scripts/eia_reachability.py

calendar:      ## build silver.calendar for every market, 2022 through next year (offline)
	@for y in $$(seq 2022 $$(( $$(date +%Y) + 1 ))); do $(ATLAS) run calendar_build --partition $$y-01-01 | grep -E '^run|FAIL'; done
	$(ATLAS) catalog

demo-b4e:      ## calendar: build 2022..next year, then show 2026 holidays, weekends and DST days per zone
	$(MAKE) calendar
	$(PY) scripts/calendar_show.py 2026 $(or $(LAKE_ROOT),lake)

demo-e1:       ## offline: real saved EIA responses through the client (paging, truncation, failures, key handling)
	$(PY) -m pytest -v -c pipelines/pyproject.toml pipelines/tests/unit/test_eia_client.py

demo-e3:       ## offline: real EIA-930 fuel responses -> silver.generation (mapping, gaps, negatives)
	$(PY) -m pytest -v -c pipelines/pyproject.toml pipelines/tests/unit/test_eia_fuel.py

demo-e5:       ## offline: real EIA generator inventory (storage) -> silver.storage_capacity (mapping, partial month, checks)
	$(PY) -m pytest -v -c pipelines/pyproject.toml pipelines/tests/unit/test_eia_storage.py

demo-e4:       ## offline: real EIA Henry Hub response -> silver.fuel_carbon_prices (month partition, weekend/unit/series checks)
	$(PY) -m pytest -v -c pipelines/pyproject.toml pipelines/tests/unit/test_eia_gas.py

demo-e2:       ## offline: real EIA-930 responses -> silver.demand / silver.interchange (DST, vintages, gaps)
	$(PY) -m pytest -v -c pipelines/pyproject.toml pipelines/tests/unit/test_eia_region.py

EIA_FROM ?= $(shell date -u -d '30 days ago' +%Y-%m-%d)
EIA_TO   ?= $(shell date -u -d '2 days ago' +%Y-%m-%d)
ingest-eia:    ## OWNER-RUN (network, EIA_API_KEY): EIA-930 demand, interchange and generation by fuel, every BA, EIA_FROM..EIA_TO
	$(ATLAS) run eia930_region_daily --partition $(EIA_FROM) --to $(EIA_TO)
	$(ATLAS) run eia930_fuel_daily --partition $(EIA_FROM) --to $(EIA_TO)
	$(ATLAS) catalog

gold-eia:      ## offline: build gold.fundamentals_hourly from the silver already in the lake, every BA, EIA_FROM..EIA_TO (after ingest-eia)
	$(ATLAS) run eia930_gold_daily --partition $(EIA_FROM) --to $(EIA_TO)
	$(ATLAS) catalog

e7-charts:     ## offline: net-load duck curve per BA (weekday vs weekend) from current gold -> docs/walkthroughs/e7-net-load-<ba>.svg
	$(PY) scripts/e7_charts.py --lake-root $(or $(LAKE_ROOT),lake) --out docs/walkthroughs

demo-e7:       ## offline: real EIA responses -> silver -> gold fundamentals and storage buildout (definitions, gaps, rebuild hashes)
	$(PY) -m pytest -v -c pipelines/pyproject.toml pipelines/tests/unit/test_gold_fundamentals.py

GAS_FROM ?= 2022-04-01
GAS_TO   ?= $(shell date -u +%Y-%m-01)
ingest-eia-gas: ## OWNER-RUN (network, EIA_API_KEY): Henry Hub daily spot, one month partition at a time, GAS_FROM..GAS_TO
	set -e; for m in $$($(PY) scripts/months.py $(GAS_FROM) $(GAS_TO)); do $(ATLAS) run eia_henry_hub_monthly --partition $$m; done
	$(ATLAS) catalog

STORAGE_FROM ?= 2022-04-01
STORAGE_TO   ?= $(shell date -u -d '2 months ago' +%Y-%m-01)
ingest-eia-storage: ## OWNER-RUN (network, EIA_API_KEY): US storage generator inventory, one report month at a time
	set -e; for m in $$($(PY) scripts/months.py $(STORAGE_FROM) $(STORAGE_TO)); do $(ATLAS) run eia_storage_monthly --partition $$m; done
	$(ATLAS) catalog

FAULT_TESTS = ^(TestKillAfterAckRunIsDurable|TestConcurrentDuplicateSubmitsCreateOneRun|TestConcurrentDifferentKeysOneWinner|TestConcurrentClaimersNeverDoubleClaim|TestConcurrentLastCompletionsFinishTheRun|TestStaleTokenAndReplacedAttemptAreRejected|TestCrashedWorkerTaskIsReRun|TestPausedWorkerCannotOverwriteNewAttempt|TestExpiredLeaseIsFencedBeforeTheReaperRuns|TestReaperSkipsALockedTask|TestExpiriesCountAsAttempts|TestHundredPartitionsWithRandomWorkerDeaths|TestConcurrentParentCompletionsReadyTheChild|TestLimitKeyConcurrencyNeverExceeded|TestRateLimitedFailurePausesKeyAndRecovers|TestTickCrashOrOverlapCreatesEachPartitionOnce|TestEveryLateRunHasExactlyOneMissedEvent|TestFencedOutAttemptsOutputNeverBecomesCurrent|TestFailedBlockingCheckLeavesPointerAndCancelsDependents|TestLongPollClaimWakesOnNotify)$$
fault:         ## every crash/race/stale-worker/fault scenario in one command (Go with -race, then Python)
	@mkdir -p bin; go test -race -count=1 -v -run '$(FAULT_TESTS)' ./... > bin/fault-go.log 2>&1; rc=$$?; 	  grep -E '^(--- |ok|FAIL|panic)' bin/fault-go.log; exit $$rc
	$(PY) -m pytest -q -c pipelines/pyproject.toml pipelines/tests -k "not_published or http_failures or lost_response or stale or unreachable or missing_token or wrong_day or missing_interval or duplicate_position or unknown_series or tampered"

pipelines-venv: ## create pipelines/.venv and install the package with pinned deps
	python -m venv pipelines/.venv
	$(firstword $(wildcard pipelines/.venv/Scripts/python.exe pipelines/.venv/bin/python)) -m pip install -e "pipelines[dev]"

.PHONY: demo-lt-e0
demo-lt-e0:    ## Offline Phase E preparation checklist; no downloads, installs or model solves
	$(PY) -m atlas_pipelines.lt.preflight

LT_PY ?= local_only/lt/pypsa-eur/.pixi/envs/default/python.exe
.PHONY: demo-lt-e0-inputs
demo-lt-e0-inputs: ## Inspect verified local TYNDP inputs; incomplete draft JSON, no model run
	$(LT_PY) scripts/lt_e0_draft.py

.PHONY: demo-lt-e0-carbon
demo-lt-e0-carbon: ## Offline, internal monthly EUA proxy from owner-fetched EEX history
	$(LT_PY) scripts/lt_e0_carbon.py

.PHONY: lt-co2-file lt-demand-gaps-fetch lt-demand-gaps-build lt-demand-gaps-operator-fetch lt-demand-gaps-operator-build lt-demand-gaps-estimate lt-hydro-reservoirs-fetch lt-hydro-generation-fetch lt-hydro-ror-fetch lt-hydro-inflow-build
lt-co2-file:   ## Offline: PyPSA-Eur hourly CO2 file from the verified EEX proxy (YEARS=2023)
	$(LT_PY) scripts/lt_co2_price_file.py --years $(or $(YEARS),2023)
lt-hydro-reservoirs-fetch: ## OWNER-RUN, network, ENTSOE_TOKEN: ENTSO-E weekly reservoir filling 2015-2025 for the LT zones (DRY=1 lists only; ONLY=SE02AC:2016,... retries)
	$(PY) scripts/lt_hydro_reservoir_fetch.py fetch $(if $(DRY),--dry-run,) $(if $(ONLY),--only $(ONLY),)
lt-hydro-generation-fetch: ## OWNER-RUN, network, ENTSOE_TOKEN: ENTSO-E reservoir hydro generation (A75 B12) 2022-2025 for the LT zones (DRY=1 lists only; ONLY=... retries)
	$(PY) scripts/lt_hydro_reservoir_fetch.py fetch-generation $(if $(DRY),--dry-run,) $(if $(ONLY),--only $(ONLY),)
lt-hydro-ror-fetch: ## OWNER-RUN, network, ENTSOE_TOKEN: ENTSO-E run-of-river generation (A75 B11) 2022-2025 for FI/NO/SE zones, comparison only (DRY=1 lists only; ONLY=... retries)
	$(PY) scripts/lt_hydro_reservoir_fetch.py fetch-generation --ror $(if $(DRY),--dry-run,) $(if $(ONLY),--only $(ONLY),)
lt-hydro-inflow-build: ## Offline: reservoir targets + implied weekly inflow (delta storage + B12 generation), model-vs-observed monthly shape, reshape factors for patch 0008 (NET=..., YEAR=2023)
	$(PY) scripts/lt_hydro_reservoir_fetch.py build
	$(PY) scripts/lt_hydro_reservoir_fetch.py build-inflow
	$(LT_PY) scripts/lt_hydro_inflow_compare.py $(or $(NET),local_only/lt/pypsa-eur/results/atlas-hist-year-2023/networks/solved_2050.nc) $(or $(YEAR),2023)
	$(PY) scripts/lt_hydro_reservoir_fetch.py build-inflow-shape --year $(or $(YEAR),2023)
lt-demand-gaps-fetch: ## OWNER-RUN, network, ENTSOE_TOKEN: ENTSO-E load for the days missing in PyPSA-Eur's demand (YEAR=2023 default; DRY=1 lists only)
	$(PY) scripts/lt_demand_gap_fetch.py fetch $(if $(DRY),--dry-run,) $(if $(YEAR),--year $(YEAR),)
lt-demand-gaps-build: ## Offline: overlap check + demand supplement from the latest fetch (never fills)
	$(PY) scripts/lt_demand_gap_fetch.py build $(if $(YEAR),--year $(YEAR),)
lt-demand-gaps-operator-fetch: ## OWNER-RUN, network: RTE/Energinet demand for hours ENTSO-E lacks (DRY=1 lists only)
	$(PY) scripts/lt_demand_gap_fetch.py operator-fetch $(if $(DRY),--dry-run,) $(if $(YEAR),--year $(YEAR),)
lt-demand-gaps-operator-build: ## Offline: overlap check per operator candidate; final demand supplement
	$(PY) scripts/lt_demand_gap_fetch.py operator-build $(if $(YEAR),--year $(YEAR),)
lt-demand-gaps-estimate: ## Offline, OWNER EXCEPTION: flagged linear interpolation for remaining runs <= 2 h
	$(PY) scripts/lt_demand_gap_fetch.py estimate $(if $(YEAR),--year $(YEAR),)

pipelines-test: ## Python unit, golden and property tests (no network)
	$(PY) -m pytest -q -c pipelines/pyproject.toml pipelines/tests

pipelines-run: ## local runner, e.g. make pipelines-run P=demo_grid_iex_dam PART=2026-11-24
	$(ATLAS) run $(P) --partition $(PART)

lake-catalog:  ## rebuild <lake>/catalog.duckdb views over current partitions
	$(ATLAS) catalog

demo-b0:       ## run a partition twice (same hash, new attempt), rebuild catalog, query it
	$(ATLAS) markets
	$(ATLAS) run demo_grid_iex_dam --partition 2026-11-24
	$(ATLAS) run demo_grid_iex_dam --partition 2026-11-24
	$(ATLAS) catalog
	$(ATLAS) show demo.grid_iex_dam

fixture-openmeteo: ## OWNER-RUN (network): save real Open-Meteo responses for golden tests
	$(ATLAS) fetch-fixture openmeteo --location entsoe:DE_LU --date 2026-11-18
	$(ATLAS) fetch-fixture openmeteo --location entsoe:DE_LU --date 2026-03-29
	$(ATLAS) fetch-fixture openmeteo --location entsoe:DE_LU --date 2025-10-26
	$(ATLAS) fetch-fixture openmeteo --location entsoe:ES --date 2026-11-18
	$(ATLAS) fetch-fixture openmeteo --location entsoe:SE3 --date 2026-11-18

demo-b1:       ## offline: real ENTSO-E files through parser, checks and the pipeline (no network, no token)
	$(PY) -m pytest -v -c pipelines/pyproject.toml pipelines/tests/golden/test_entsoe_golden.py \
		pipelines/tests/unit/test_entsoe.py -k "fixture or compressed or selection or pipeline or not_published or revision"

ENTSOE_FUND_DAYS ?= 2026-11-18:normal 2026-03-29:spring_forward 2025-10-26:fall_back
ENTSOE_FUND_DATA ?= load_actual load_forecast_da generation_actual wind_solar_forecast_da
ENTSOE_BAL_DATA ?= reserves_daily imbalance_prices
fixture-entsoe-balancing: ## OWNER-RUN (network, ENTSOE_TOKEN): reserve capacity + imbalance price fixtures, 3 zones x 3 days (B4c)
	@for z in DE_LU ES SE3; do for dl in $(ENTSOE_FUND_DAYS); do for d in $(ENTSOE_BAL_DATA); do \
	  $(ATLAS) fetch-fixture entsoe --zone $$z --date $${dl%%:*} --data $$d --label $${dl##*:}_$$d || true; \
	done; done; done

fixture-entsoe-fundamentals: ## OWNER-RUN (network, ENTSOE_TOKEN): load + generation fixtures, 3 zones x 3 days x 4 items (B4a/B4b)
	@for z in DE_LU ES SE3; do for dl in $(ENTSOE_FUND_DAYS); do for d in $(ENTSOE_FUND_DATA); do \
	  $(ATLAS) fetch-fixture entsoe --zone $$z --date $${dl%%:*} --data $$d --label $${dl##*:}_$$d || true; \
	done; done; done

fixture-openmeteo-runs: ## OWNER-RUN (network): Open-Meteo Single Runs (ECMWF IFS) responses for D1: 3 points x the D-1 00 UTC runs of a normal day, both DST days and an early-archive day, plus one run before the archive starts (an error answer)
	-$(ATLAS) fetch-fixture openmeteo-run --location entsoe:DE_LU --run 2026-11-17T00:00
	-$(ATLAS) fetch-fixture openmeteo-run --location entsoe:DE_LU --run 2026-03-28T00:00
	-$(ATLAS) fetch-fixture openmeteo-run --location entsoe:DE_LU --run 2025-10-25T00:00
	-$(ATLAS) fetch-fixture openmeteo-run --location entsoe:DE_LU --run 2024-03-15T00:00
	-$(ATLAS) fetch-fixture openmeteo-run --location entsoe:ES --run 2026-11-17T00:00
	-$(ATLAS) fetch-fixture openmeteo-run --location entsoe:ES --run 2026-03-28T00:00
	-$(ATLAS) fetch-fixture openmeteo-run --location entsoe:ES --run 2025-10-25T00:00
	-$(ATLAS) fetch-fixture openmeteo-run --location entsoe:ES --run 2024-03-15T00:00
	-$(ATLAS) fetch-fixture openmeteo-run --location entsoe:SE3 --run 2026-11-17T00:00
	-$(ATLAS) fetch-fixture openmeteo-run --location entsoe:SE3 --run 2026-03-28T00:00
	-$(ATLAS) fetch-fixture openmeteo-run --location entsoe:SE3 --run 2025-10-25T00:00
	-$(ATLAS) fetch-fixture openmeteo-run --location entsoe:SE3 --run 2024-03-15T00:00
	-$(ATLAS) fetch-fixture openmeteo-run --location entsoe:DE_LU --run 2024-02-01T00:00

fixture-entsoe-neighbours: ## OWNER-RUN (network, ENTSOE_TOKEN): day-ahead price fixtures for the 15 Phase D neighbour zones: a normal day, both DST days, the 15-min switch day
	@for z in FR NL BE AT PL CZ DK1 DK2 CH NO2 SE4 PT SE2 NO1 FI; do for dl in 2026-11-18:normal 2026-03-29:spring_dst 2025-10-26:fall_dst 2025-10-01:first_15min; do \
	  $(ATLAS) fetch-fixture entsoe --zone $$z --date $${dl%%:*} --label $${dl##*:} || true; \
	done; done

fixture-entsoe-a01: ## OWNER-RUN (network, ENTSOE_TOKEN): re-fetch ES fixtures with contract type A01
	$(ATLAS) fetch-fixture entsoe --zone ES --date 2026-11-18 --label normal_A01
	$(ATLAS) fetch-fixture entsoe --zone ES --date 2025-09-30 --label last_hourly_A01
	$(ATLAS) fetch-fixture entsoe --zone ES --date 2025-10-01 --label first_15min_A01
	$(ATLAS) fetch-fixture entsoe --zone ES --date 2025-10-26 --label fall_dst_A01
	$(ATLAS) fetch-fixture entsoe --zone ES --date 2026-03-29 --label spring_dst_A01
	$(ATLAS) fetch-fixture entsoe --zone ES --date 2025-03-30 --label spring_hourly_A01

FROM ?= 2026-11-17
TO   ?= 2026-11-23
ingest-entsoe: ## OWNER-RUN (network, ENTSOE_TOKEN): ingest FROM..TO for all zones into the local lake
	$(ATLAS) run prices_entsoe_daily --partition $(FROM) --to $(TO)
	$(ATLAS) catalog

demo-b6:       ## offline: B6 validation tests on real EIA silver, then today's data-quality report from the lake
	$(PY) -m pytest -v -c pipelines/pyproject.toml pipelines/tests/unit/test_validation_b6.py pipelines/tests/unit/test_reconcile_report.py
	$(ATLAS) dq-report --date $$(date -u +%Y-%m-%d)

demo-b4ab:     ## offline: ENTSO-E load + generation on the owner's real local-only documents (incl. the real DST-day gaps)
	$(PY) -m pytest -v -c pipelines/pyproject.toml pipelines/tests/golden/test_entsoe_load_golden.py pipelines/tests/golden/test_entsoe_generation_golden.py pipelines/tests/unit/test_entsoe_load_pipeline.py pipelines/tests/unit/test_entsoe_generation_pipeline.py

ingest-entsoe-fundamentals: ## OWNER-RUN (network, ENTSOE_TOKEN): load + generation FROM..TO for all zones into the local lake
	$(ATLAS) run load_entsoe_daily --partition $(FROM) --to $(TO)
	$(ATLAS) run generation_entsoe_daily --partition $(FROM) --to $(TO)
	$(ATLAS) catalog

demo-c1:       ## offline: battery optimiser on a two-price and a negative-price day (schedule, SoC, revenue, MILP fallback)
	$(PY) scripts/demo_c1.py

demo-c2:       ## read-only: a month of TB1/TB2/TB4 spreads for DE_LU, ES, SE3 from Atlas's current silver (MONTH=YYYY-MM, default 2026-10)
	$(PY) scripts/demo_c2.py $(or $(MONTH),2026-10)

demo-c3:       ## own DB + lake: October's real price answers, then sim_entsoe_daily 1h/2h/4h backfill with a worker killed twice; integrity + recompute
	bash scripts/demo-c3.sh

demo-c4:       ## as demo-c3, then one day's forecast vs actual and both schedules; perfect vs realistic revenue and capture per zone
	bash scripts/demo-c3.sh c4

demo-c5:       ## as demo-c3, then ECB rates (saved real answer) and October's index per zone, size and band in EUR/USD; publishing gate
	bash scripts/demo-c3.sh c5

demo-c6:       ## read-only from Atlas: sweep duration x RTE x cycles for one zone and month (ZONE=ES MONTH_FROM/MONTH_TO), summary in reports/studies
	$(ATLAS) sim run --spec config/assets/representative/2h.yaml --zone $(or $(ZONE),ES) --from $(or $(MONTH_FROM),2026-10-01) --to $(or $(MONTH_TO),2026-10-31) --from-atlas --sweep duration=1,2,4 rte=0.85,0.88,0.92 cycles=1,1.5,2 --out reports/studies/demo-c6

demo-c7:       ## read-only from Atlas: LP vs independent DP oracle on 12 real days per zone x 1h/2h/4h, then solver throughput + MILP share over every day (reports/crosscheck, reports/measurements)
	$(ATLAS) sim crosscheck --from $(or $(FROM),2022-04-01) --to $(or $(TO),2026-11-28) --per-zone $(or $(PER_ZONE),12) --from-atlas --out reports/crosscheck/demo-c7
	$(ATLAS) sim measure --from $(or $(FROM),2022-04-01) --to $(or $(TO),2026-11-28) --from-atlas --out reports/measurements/demo-c7

pypsa-venv:    ## once: isolated pipelines/.venv-pypsa with the package + PyPSA (pins in pipelines/constraints-pypsa.txt; ADR-C06)
	python -m venv pipelines/.venv-pypsa
	$(firstword $(wildcard pipelines/.venv-pypsa/Scripts/python.exe pipelines/.venv-pypsa/bin/python)) -m pip install -c pipelines/constraints-pypsa.txt -e "pipelines[dev,pypsa]"

c7-pypsa-test: ## PyPSA cross-check tests (in .venv-pypsa; they skip in the main venv)
	$(firstword $(wildcard pipelines/.venv-pypsa/Scripts/python.exe pipelines/.venv-pypsa/bin/python)) -m pytest -q -W ignore::FutureWarning -c pipelines/pyproject.toml pipelines/tests/sim/test_pypsa_check.py

c7-pypsa:      ## read-only from Atlas: PyPSA vs LP vs DP oracle on PER_ZONE days per zone x 1h/2h/4h (reports/crosscheck/c7_pypsa)
	$(firstword $(wildcard pipelines/.venv-pypsa/Scripts/python.exe pipelines/.venv-pypsa/bin/python)) -W ignore scripts/c7_pypsa.py $(or $(LAKE_ROOT),lake) $(or $(FROM),2022-04-01) $(or $(TO),2026-11-28) $(or $(PER_ZONE),12)

demo-c8:       ## as demo-c5, then October's spreads and the monthly cross-market internal report through Atlas; re-run gives the same bytes; export to reports/internal/demo-c8
	bash scripts/demo-c3.sh c8

c8-reports:    ## OWNER-RUN after the report backfill: copy the current monthly reports (MONTHS="2025-12 2026-01 ...") to reports/internal/
	$(ATLAS) internal-report --month $(MONTHS) --from-atlas

demo-d1:       ## read-only: one real day's point-in-time feature frame (ZONE=DE_LU DAY=2026-11-20), each input's known_at vs as_of, and the leakage guard refusing D's own prices
	$(PY) scripts/demo_d1.py $(or $(LAKE_ROOT),lake) $(or $(ZONE),DE_LU) $(or $(DAY),2026-11-20)

demo-d2:       ## read-only: naive forecasters through the full walk-forward protocol for one zone and fold (ZONE=DE_LU D2_FROM=2024-01-01 D2_TO=2024-03-31): money via the Phase C harness, accuracy, ranges, DM
	$(ATLAS) forecast backtest --zone $(or $(ZONE),DE_LU) --from $(or $(D2_FROM),2024-01-01) --to $(or $(D2_TO),2024-03-31) --models naive --from-atlas --out reports/forecast/backtests/demo-d2

demo-d3:       ## read-only: LEAR vs the naive baselines, walk-forward with weekly refits on up to 1,092 days of history (ZONE=DE_LU D3_FROM=2024-01-01 D3_TO=2024-03-31); DM tests vs persistence
	$(ATLAS) forecast backtest --zone $(or $(ZONE),DE_LU) --from $(or $(D3_FROM),2024-01-01) --to $(or $(D3_TO),2024-03-31) --models naive,lear --train-days 1092 --from-atlas --out reports/forecast/backtests/demo-d3

demo-d4:       ## read-only: LightGBM quantiles (5 seeds) vs LEAR and the naive baselines, walk-forward weekly refits (ZONE=DE_LU D4_FROM=2024-01-01 D4_TO=2024-03-31); DM vs LEAR; seed spread
	$(ATLAS) forecast backtest --zone $(or $(ZONE),DE_LU) --from $(or $(D4_FROM),2024-01-01) --to $(or $(D4_TO),2024-03-31) --models naive,lear,lgbm --seeds 0,1,2,3,4 --reference lear --train-days 1092 --from-atlas --out reports/forecast/backtests/demo-d4

demo-d8:       ## read-only DRY RUN of the next shadow forecast on the real lake (ZONE=DE_LU): live-mode inputs, models, run time vs gate closure; writes nothing (refuses after gate closure, like the task)
	$(PY) scripts/demo_d8.py $(or $(LAKE_ROOT),lake) $(or $(ZONE),DE_LU)

demo-d5:       ## read-only: CQR recalibration (LEAR, LightGBM s0) and the IQR dispatch diagnostic vs median dispatch (ZONE=DE_LU D5_FROM=2024-01-01 D5_TO=2024-03-31): coverage and money, kept only by the money rule
	$(ATLAS) forecast backtest --zone $(or $(ZONE),DE_LU) --from $(or $(D5_FROM),2024-01-01) --to $(or $(D5_TO),2024-03-31) --models naive,lear,lgbm,cqr --seeds 0 --dispatch median,iqr --reference lear --train-days 1092 --from-atlas --out reports/forecast/backtests/demo-d5

demo-d7:       ## read-only: rolling 48 h planning vs the daily 50% reset for every model of the demo-d5 backtest (run make demo-d5 first): money per spec, perfect-foresight rolling bound
	$(ATLAS) forecast rolling --zone $(or $(ZONE),DE_LU) --backtest reports/forecast/backtests/demo-d5 --from-atlas

serve:         ## D10: read-only serving API on 127.0.0.1:8090 (views over lake/catalog.duckdb; rebuild with make lake-catalog-atlas)
	$(ATLAS) serve --port $(or $(PORT),8090)

.PHONY: gridstatus-schedule gridstatus-live
.PHONY: us-fundamentals-live us-fundamentals-schedule
.PHONY: us-shadow-live us-shadow-schedule
us-shadow-schedule: ## apply prospective US forecasts and next-day scoring
	$(ATLAS) schedules apply config/schedules/us_shadow.yaml

us-shadow-live: ## supervised local-only US forecast/scoring worker
	WORKER_SCRIPT=scripts/us_shadow_worker.py LOGS=lake/_logs/us-shadow bash scripts/gridstatus-live.sh

us-fundamentals-schedule: ## start accumulating observed ERCO/PJM fundamentals
	$(ATLAS) schedules apply config/schedules/us_fundamentals.yaml

us-fundamentals-live: ## supervise only the two-region EIA fundamentals worker
	WORKER_SCRIPT=scripts/us_fundamentals_worker.py LOGS=lake/_logs/us-fundamentals bash scripts/gridstatus-live.sh

gridstatus-schedule: ## apply the approved US daily schedules; start worker separately
	$(ATLAS) schedules apply config/schedules/gridstatus.yaml

gridstatus-live: ## supervise one worker for US live daily DAGs (Atlas must be running)
	bash scripts/gridstatus-live.sh

lake-catalog-atlas: ## rebuild lake/catalog.duckdb from Atlas's current pointers (what the serving views read)
	$(ATLAS) catalog --from-atlas

dashboard-venv: ## once: dashboard/.venv with Streamlit (pins in dashboard/constraints.txt)
	python -m venv dashboard/.venv
	$(firstword $(wildcard dashboard/.venv/Scripts/python.exe dashboard/.venv/bin/python)) -m pip install -r dashboard/constraints.txt

dashboard:     ## D10: internal Streamlit dashboard on localhost (needs make serve running in another terminal)
	$(firstword $(wildcard dashboard/.venv/Scripts/python.exe dashboard/.venv/bin/python)) -m streamlit run dashboard/app.py --server.address 127.0.0.1 --server.port $(or $(DASH_PORT),8501) --browser.gatherUsageStats false

demo-b4c:      ## offline: ENTSO-E reserve capacity + imbalance prices on the real local-only answers (codes from the official code list)
	$(PY) -m pytest -v -c pipelines/pyproject.toml pipelines/tests/golden/test_entsoe_balancing_golden.py pipelines/tests/unit/test_entsoe_balancing_pipeline.py

ingest-entsoe-balancing: ## OWNER-RUN (network, ENTSOE_TOKEN): reserves + imbalance prices FROM..TO for all zones into the local lake
	$(ATLAS) run balancing_entsoe_daily --partition $(FROM) --to $(TO)
	$(ATLAS) catalog

gold-entsoe:   ## offline: gold net load + generation mix from the ENTSO-E silver in the lake, FROM..TO (after ingest-entsoe-fundamentals)
	$(ATLAS) run entsoe_gold_daily --partition $(FROM) --to $(TO)
	$(ATLAS) catalog

demo-b10:      ## offline: owner mapping (v2), per-series completeness, gold net load blocking only gap intervals, re-fetch closing the gap
	$(PY) -m pytest -v -c pipelines/pyproject.toml pipelines/tests/unit/test_fuel_mapping.py pipelines/tests/unit/test_entsoe_net_load.py pipelines/tests/golden/test_entsoe_generation_golden.py pipelines/tests/unit/test_entsoe_generation_pipeline.py

entsoe-schedule: up migrate ## OWNER-RUN: register the ENTSO-E load/generation/gold pipelines and apply config/schedules/entsoe.yaml (control plane running)
	$(ATLAS) limits sync
	$(ATLAS) schedules apply config/schedules/entsoe.yaml

.PHONY: demo-gridstatus gridstatus-preflight
demo-gridstatus: ## Offline seven-day single-hub pilot using saved real fixtures
	$(PY) scripts/gridstatus_demo.py

gridstatus-preflight: ## OWNER-RUN: account limits; does not configure budget or fetch prices
	$(PY) scripts/gridstatus_preflight.py
lt-calibrate-fit: ## Offline: fit E3 calibration candidates on a hindcast run's fit years (RUN=atlas-hist-year-2023)
	$(PY) scripts/lt_calibrate.py fit --run $(or $(RUN),atlas-hist-year-2023)
lt-calibrate-score: ## Offline: score candidates on RUN for YEAR (IN_SAMPLE=1 for a fit year; FIT_RUN=.. to apply another run's fit)
	$(PY) scripts/lt_calibrate.py score --run $(RUN) --year $(YEAR) $(if $(IN_SAMPLE),--in-sample,) $(if $(FIT_RUN),--fit-run $(FIT_RUN),)
lt-e4-de-draft: ## Offline: extract Germany (DE00+LUG1) TYNDP 2026 NT inputs with source cells (draft, local_only)
	$(LT_PY) scripts/lt_e4_de_draft.py
lt-e4-fetch-head: ## OWNER-RUN, network: sizes of the E4 inputs (config/lt/e4-fetch-request.yaml); downloads nothing
	$(PY) scripts/lt_e4_fetch.py head
lt-e4-fetch: ## OWNER-RUN, network: download the E4 inputs with caps and receipts into local_only/lt/raw/e4-<stamp>/
	$(PY) scripts/lt_e4_fetch.py fetch
lt-e4-fetch-readme: ## OWNER-RUN, network: the TYNDP model-input README (config/lt/e4-fetch-request-readme.yaml)
	$(PY) scripts/lt_e4_fetch.py fetch --request config/lt/e4-fetch-request-readme.yaml
lt-e4-fetch-kpi-head: ## OWNER-RUN, network: size of the TYNDP NT+ KPI dashboard; downloads nothing
	$(PY) scripts/lt_e4_fetch.py head --request config/lt/e4-fetch-request-kpi.yaml
lt-e4-fetch-kpi: ## OWNER-RUN, network: the TYNDP NT+ KPI dashboard (config/lt/e4-fetch-request-kpi.yaml)
	$(PY) scripts/lt_e4_fetch.py fetch --request config/lt/e4-fetch-request-kpi.yaml
lt-e4-inputs: ## Offline: E4 inputs for every modelled country (demand, fleet, hydro, grid, BTM, variant prices, HICP) with source cells (~5 min)
	$(LT_PY) -X utf8 scripts/lt_e4_inputs.py
