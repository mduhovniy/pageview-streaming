#!/usr/bin/env bash
# Independence and recovery demo, run against the local stack started with `docker compose up -d --wait`.
#
#  1. add extra live traffic with duplicates and delayed visits, on top of the always-on generator
#  2. stop ONLY the aggregation job with a savepoint while traffic continues
#  3. show the raw job keeps its job id and keeps archiving
#  4. resubmit the aggregation job from its savepoint and show the paused minutes are published,
#     because admission uses broker append time, not processing time
#
# Usage: scripts/demo-independent-restart.sh [pause-seconds] [peer]   (defaults: 75, agg; peer can be raw)
set -euo pipefail
cd "$(dirname "$0")/.."

PAUSE="${1:-75}"
JOB="${2:-agg}"
PEER=$([ "$JOB" = agg ] && echo raw || echo agg)
name() { [ "$1" = raw ] && echo pageview-raw-stream || echo pageview-postcode-agg-stream; }
job_id() { curl -fsS localhost:8081/jobs/overview | tr '{' '\n' | grep "\"name\":\"$(name "$1")\"" | grep '"state":"RUNNING"' | sed -n 's/.*"jid":"\([0-9a-f]*\)".*/\1/p' | head -1 || true; }
metric() { curl -fsS "localhost:9090/api/v1/query" --data-urlencode "query=$1" | sed -n 's/.*"value":\[[^,]*,"\([^"]*\)"\].*/\1/p'; }
step() { printf '\n== %s\n' "$*"; }

step "Adding extra traffic: 2 visits/s, 10% duplicates, 5% delayed by 10 s"
docker compose rm -sf live >/dev/null 2>&1 || true
docker rm -f pageview-live >/dev/null 2>&1 || true
docker compose run -d --no-deps --name pageview-live \
  -e MODE=live -e RATE_PER_SEC=2 -e DUPLICATE_PERCENT=10 -e LATE_PERCENT=5 -e DELAY_SECONDS=10 \
  -e IDLE_AFTER_COMPLETION=false generator >/dev/null
sleep 20

PEER_ID=$(job_id "$PEER")
step "Peer ($PEER) job id before: $PEER_ID"
step "Stopping $JOB with a savepoint"
docker compose run --rm -T admin stop "$JOB" | grep flink-admin
STOPPED_AT=$(date -u +%s)

step "Traffic continues for ${PAUSE}s while $JOB is stopped"
A1=$(metric 'sum(flink_taskmanager_job_task_operator_raw_records_appended)')
sleep "$PAUSE"
A2=$(metric 'sum(flink_taskmanager_job_task_operator_raw_records_appended)')
echo "raw records appended (since its last restore): $A1 -> $A2"

step "Resubmitting $JOB from its savepoint"
docker compose run --rm -T admin submit "$JOB" | grep flink-admin

PEER_AFTER=$(job_id "$PEER")
step "Peer ($PEER) job id after: $PEER_AFTER"
if [ "$PEER_ID" != "$PEER_AFTER" ]; then echo "FAIL: peer job id changed"; exit 1; fi
echo "PASS: peer kept running with the same job id"

step "Waiting for the paused minutes to be published"
LAST_PAUSED=$(( (STOPPED_AT + PAUSE) / 60 * 60 - 60 ))
for _ in $(seq 1 60); do
  last=$(metric 'flink_taskmanager_job_task_operator_last_published_minute_seconds{job_name="pageview_postcode_agg_stream"}')
  if [ -n "$last" ] && [ "${last%.*}" -ge "$LAST_PAUSED" ]; then break; fi
  sleep 3
done
echo "last published minute: $(date -u -d "@${last%.*}" +%H:%M 2>/dev/null || date -u -r "${last%.*}" +%H:%M)"
curl -fsS "http://localhost:4566/pageview-streaming-local?list-type=2&prefix=agg/" \
  | grep -o '<Key>[^<]*</Key>' | sed 's/<[^>]*>//g' | tail -5

step "Stopping the extra traffic (the always-on generator keeps running)"
docker rm -f pageview-live >/dev/null
echo "done: open Grafana, or start the DuckDB watcher (docker compose --profile watch up -d watch), to compare raw and live counts"
