#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

flink=${FLINK_REST_URL:-http://localhost:8081}
prometheus=${PROMETHEUS_URL:-http://localhost:9090}
pause=${1:-75}
job=${2:-agg}
if [[ ! "$pause" =~ ^[1-9][0-9]*$ || ! "$job" =~ ^(agg|raw)$ ]]; then
  echo "Usage: $0 [pause-seconds] [agg|raw]" >&2
  exit 2
fi

# Require exactly one running instance of each peer, before and after the stop.
peers() {
  curl -fsS --max-time 5 "$flink/jobs/overview" |
    jq -er --arg peer "$peer" '
      [.jobs[] | select(.state == "RUNNING" and (.name == $peer or .name == "pageview-generator-stream"))]
      | sort_by(.name) | if (map(.name) | unique | length) == 2 and length == 2
        then map(.jid) | join(" ") else error("Expected two running peers") end'
}

if [[ "$job" == agg ]]; then
  peer=pageview-raw-stream
  metric=last_published_minute_seconds
else
  peer=pageview-postcode-agg-stream
  metric=raw_last_publish_timestamp_seconds
fi

before=$(peers)
docker compose run --rm -T admin stop "$job"
resume() { docker compose run --rm -T admin submit "$job"; }
trap resume EXIT
started=$(date +%s)
echo "Paused $job for $pause seconds. Running peers $before"
sleep "$pause"
trap - EXIT
resume

target=$started
if [[ "$job" == agg ]]; then
  target=$(( (started + pause) / 60 * 60 - 60 ))
  if (( target < started / 60 * 60 )); then target=$((started / 60 * 60)); fi
fi
for _ in $(seq 1 60); do
  last=$(curl -fsS --max-time 5 -G "$prometheus/api/v1/query" \
    --data-urlencode "query=max(flink_taskmanager_job_task_operator_$metric)" |
    jq -er '.data.result[0].value[1] // "0" | tonumber | floor')
  if (( last >= target )); then
    [[ "$(peers)" == "$before" ]] || { echo "Peer job ID changed" >&2; exit 1; }
    echo "PASS $job resumed publishing. Both peer job IDs are unchanged."
    exit 0
  fi
  sleep 3
done
echo "$job did not publish through $target within three minutes" >&2
exit 1
