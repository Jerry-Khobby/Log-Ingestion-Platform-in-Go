#!/usr/bin/env bash
# E1: the four insert strategies end to end, with 4 workers and batches of 500.
#
#   bash loadtest/experiments/e1_insert_strategies.sh
#   go run ./cmd/benchreport results/e1/*.json
#
# Two runs per strategy, each repeated REPEATS times (strategies take turns,
# so slow drift in the machine affects them all alike):
#
#   throughput  more events than any strategy can save (bulk requests,
#               THROUGHPUT_EVENTS_PER_SEC), so "persisted events/s" is the
#               strategy's ceiling. Rejected requests are expected here.
#   latency     the same steady single-event rate for every strategy
#               (LATENCY_RATE requests/s), low enough for all of them, so the
#               latency and lag figures can be compared.
#
# Takes about 40 minutes with the defaults.
cd "$(dirname "$0")/../.."
source loadtest/experiments/lib.sh

REPEATS=${REPEATS:-3}
WARMUP=${WARMUP:-30s}
MEASURE=${MEASURE:-60s} # measured time after the warm-up
THROUGHPUT_EVENTS_PER_SEC=${THROUGHPUT_EVENTS_PER_SEC:-10000}
LATENCY_RATE=${LATENCY_RATE:-1000}
STRATEGIES=${STRATEGIES:-"row unnest copy-direct copy"}
OUT=${OUT:-results/e1}

total=$(( ${WARMUP%s} + ${MEASURE%s} ))s
mkdir -p "$OUT"
prepare

failed=0
for n in $(seq "$REPEATS"); do
  for s in $STRATEGIES; do
    run_once "$s, throughput" "$OUT/$s-throughput-$n.json" "INSERT_STRATEGY=$s" \
      -bulk 100 -rate $(( THROUGHPUT_EVENTS_PER_SEC / 100 )) -warmup "$WARMUP" -duration "$total" || failed=$((failed+1))
    run_once "$s, latency" "$OUT/$s-latency-$n.json" "INSERT_STRATEGY=$s" \
      -rate "$LATENCY_RATE" -warmup "$WARMUP" -duration "$total" || failed=$((failed+1))
  done
done

echo
go run ./cmd/benchreport "$OUT"/*-throughput-*.json
echo
go run ./cmd/benchreport "$OUT"/*-latency-*.json
if [ "$failed" -gt 0 ]; then echo "$failed runs failed verification" >&2; exit 1; fi
