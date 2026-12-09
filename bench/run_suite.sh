#!/usr/bin/env bash
# Runs the benchmark suite used for the README numbers. Each step: CHECKPOINT, pause,
# then a 60s k6 run. A 30s warm-up first re-populates shared_buffers / page cache.
set -u
cd "$(dirname "$0")/.."
step() {
  docker compose exec -T db psql -U usage -d usage -Atc "CHECKPOINT" >/dev/null
  sleep 10
  WRITE_RPS=$1 BATCH=$2 READ_RPS=$3 DURATION=${5:-60s} NAME=$4 make -s bench 2>&1 | grep -A6 '^==' | grep -v 'p50 0.0ms  p95 0.0ms'
}
step 200 100 300 warmup 30s
rm -f bench/results/warmup.json
step 200 100 300 mixed_20k_events_300_reads
step 500 100 0   write_only_50k_events
step 1000 1 0    write_only_single_event_1000rps
step 0 100 1000  read_only_1000rps
step 400 100 600 mixed_40k_events_600_reads
