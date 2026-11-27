# Sourced by scripts/demo-*.sh: give the demo its OWN database, recreated and migrated each run.
#
# Why it exists: the compose database `atlas` holds the real control-plane state (the 14-day
# schedule run, its uptime record, the real lake's current pointers). Demos used to share it and
# left behind pointers to their own lake (demo-b7, 45 pointers) and an hourly schedule
# (demo-a6, engine_quick) - found 2026-11-27. A demo now never connects to `atlas`.
#
# Usage:  source "$(dirname "$0")/lib/demo-db.sh" a3
# Sets:   DEMO_DB (atlas_demo_a3), DATABASE_URL (exported, for the control plane), PSQL (psql on it).
# Needs:  make up. Dropping DEMO_DB only ever touches a database named atlas_demo_*.

DEMO_DB="atlas_demo_${1:?demo name}"
case "$DEMO_DB" in atlas_demo_[a-z0-9]*) ;; *) echo "demo-db: bad name $DEMO_DB" >&2; exit 1 ;; esac
_ADMIN="docker compose -f deploy/compose/docker-compose.yml exec -T postgres psql -U atlas -d atlas -q -v ON_ERROR_STOP=1"
$_ADMIN -c "DROP DATABASE IF EXISTS $DEMO_DB WITH (FORCE)" -c "CREATE DATABASE $DEMO_DB" \
  || { echo "demo-db: could not create $DEMO_DB (is Docker Desktop running? make up)" >&2; exit 1; }
make -s migrate MIGRATE_DB="$DEMO_DB" > /dev/null || { echo "demo-db: migrate $DEMO_DB failed" >&2; exit 1; }
export DATABASE_URL="postgres://atlas:atlas@localhost:5432/$DEMO_DB?sslmode=disable"
PSQL="docker compose -f deploy/compose/docker-compose.yml exec -T postgres psql -U atlas -d $DEMO_DB"
echo "demo database: $DEMO_DB (fresh; the real database is not touched)"
