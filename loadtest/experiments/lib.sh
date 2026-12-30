# shellcheck shell=bash
# Shared helpers for the end-to-end experiments. Source it from an experiment
# script; run from the repository root with the Compose stack up.
#
# Each run starts a fresh app container ("logbench", port 8090) next to the
# Compose stack, pointed at a separate database, logs_bench, which is emptied
# before every run. Your normal app and its data are not touched.

set -euo pipefail
export MSYS_NO_PATHCONV=1 # stop Git Bash on Windows rewriting container paths

IMAGE=${IMAGE:-log-ingestion-platform-in-go-app}
NETWORK=${NETWORK:-log-ingestion-platform-in-go_default}
BENCH_PORT=${BENCH_PORT:-8090}
BENCH_DB=logs_bench
HOST_DB_URL="postgres://logs:logs@localhost:5432/$BENCH_DB?sslmode=disable"
INNER_DB_URL="postgres://logs:logs@postgres:5432/$BENCH_DB?sslmode=disable"

psql_bench() { docker compose exec -T postgres psql -q -U logs -d "$BENCH_DB" -v ON_ERROR_STOP=1 "$@"; }

# prepare builds the app image from the current code and creates and
# migrates the benchmark database.
prepare() {
  docker compose build -q app
  local exists
  exists=$(docker compose exec -T postgres psql -U logs -d logs -tAc \
    "SELECT 1 FROM pg_database WHERE datname = '$BENCH_DB'")
  if [ "$exists" != 1 ]; then
    docker compose exec -T postgres psql -q -U logs -d logs -c "CREATE DATABASE $BENCH_DB"
  fi
  docker compose run --rm -T migrate -path=/migrations -database="$INNER_DB_URL" up
}

# start_app starts the app with the default settings plus any NAME=value
# arguments, and waits until it is ready.
start_app() {
  docker rm -f logbench >/dev/null 2>&1 || true
  local envs=(
    -e STORAGE=postgres -e "DATABASE_URL=$INNER_DB_URL" -e DB_MAX_CONNECTIONS=10
    -e INSERT_STRATEGY=copy -e QUEUE_CAPACITY=10000 -e WORKER_COUNT=4
    -e BATCH_SIZE=500 -e FLUSH_INTERVAL=5s -e DATA_DIR=/tmp/data
  )
  local kv
  for kv in "$@"; do envs+=(-e "$kv"); done # later -e flags win
  docker run -d --name logbench --network "$NETWORK" -p "$BENCH_PORT:8080" "${envs[@]}" "$IMAGE" >/dev/null
  local _
  for _ in $(seq 60); do
    if [ "$(curl -s -o /dev/null -w '%{http_code}' "localhost:$BENCH_PORT/ready")" = 200 ]; then return 0; fi
    sleep 0.5
  done
  echo "the app didn't become ready; its logs:" >&2
  docker logs --tail 20 logbench >&2
  return 1
}

stop_app() { docker rm -f logbench >/dev/null 2>&1 || true; }

# empty_tables removes every row and flushes Postgres's dirty pages, so each
# run starts from the same state.
empty_tables() { psql_bench -c "TRUNCATE logs, dead_letters" -c "CHECKPOINT"; }

# run_once LABEL OUT_FILE "APP_SETTINGS" LOADGEN_FLAGS...
# APP_SETTINGS is a space-separated list of NAME=value pairs.
run_once() {
  local label=$1 out=$2 settings=$3
  shift 3
  empty_tables
  # shellcheck disable=SC2086 # split the settings list on purpose
  start_app $settings
  echo "== $label  ($settings)  -> $out"
  local status=0
  go run ./cmd/loadgen -url "http://localhost:$BENCH_PORT" -database-url "$HOST_DB_URL" \
    -label "$label" -json "$out" -verify-timeout 120s "$@" || status=$?
  stop_app
  return $status
}
