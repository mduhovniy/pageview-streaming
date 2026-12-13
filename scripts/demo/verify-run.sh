#!/usr/bin/env bash
# Post-apply acceptance test in the apply worker's tagged session. Any failure starts cleanup.
set -euo pipefail
url="${1:?dashboard url}"
url="${url%/}"
[[ "$url" =~ ^https://[a-z0-9]+\.execute-api\.eu-west-1\.amazonaws\.com$ ]] || exit 2
[[ "${RUN_ID:-}" =~ ^[0-9a-f]{16}$ && "$AWS_REGION" == eu-west-1 ]] || exit 2
deadline=$(( $(date +%s) + ${VERIFY_TIMEOUT_SECONDS:-900} ))
aws kinesis describe-stream-summary --stream-name "pv-$RUN_ID-pageviews" --output json |
  jq -e '.StreamDescriptionSummary | .StreamStatus == "ACTIVE" and .OpenShardCount == 1
    and .StreamModeDetails.StreamMode == "PROVISIONED"' >/dev/null

checkpoints() {
  # A repeated last duration does not prove progress. Require two recent, increasing completed IDs.
  local app now
  now=$(date +%s)
  for app in gen raw agg; do
    aws cloudwatch get-metric-statistics --namespace AWS/KinesisAnalytics --metric-name LastCompletedCheckpoint \
      --dimensions "Name=Application,Value=pv-$RUN_ID-$app" --statistics Maximum --period 60 \
      --start-time "$(jq -nr --argjson t "$now" '$t - 300 | todateiso8601')" \
      --end-time "$(jq -nr --argjson t "$now" '$t | todateiso8601')" --output json |
      jq -e --argjson now "$now" '
        [.Datapoints[] | select(.Maximum > 0)] | sort_by(.Timestamp) |
        length >= 2 and .[-1].Maximum > .[-2].Maximum and
        (.[-1].Timestamp | sub("\\+00:00$";"Z") | fromdateiso8601) >= $now - 180' >/dev/null || return 1
  done
}

while :; do
  if body=$(curl -fsS --max-time 10 "$url/snapshot" 2>/dev/null) &&
      jq -e '
        .schema == 1 and (now - (.generated_at | fromdateiso8601) | . >= -15 and . <= 120) and
        (.jobs | map(select(.state == "RUNNING") | .job) | sort) == ["aggregation","generator","raw"] and
        (.jobs | length) == 3 and .probe.raw == 5 and .probe.live == 4 and
        (.probe.minute | fromdateiso8601) > 0 and (.counters.duplicates | type == "number" and . >= 1) and
        (.counters.late | type == "number" and . >= 1) and
        .counters.invalid == 0 and (.counters.lag | type == "number" and . >= 0 and . < 120000) and
        .counters.lag_unit == "ms" and (.status == "ok" or .status == "idle" or .status == "stale")
      ' <<<"$body" >/dev/null && checkpoints; then
    break
  fi
  if (( $(date +%s) >= deadline )); then
    echo "Timed out waiting for a fresh probe, telemetry and advancing checkpoints" >&2
    exit 1
  fi
  echo "Waiting for the startup minute and checkpoint samples"
  sleep 15
done

check() {
  local want="$1" got
  shift
  got=$(curl -sS --max-time 10 -o /dev/null -w '%{http_code}' "$@")
  [[ "$got" == "$want" ]] || { echo "Expected HTTP $want, got $got" >&2; exit 1; }
}
check 200 "$url/"
check 200 "$url/snapshot"
check 404 "$url/metrics"
check 404 -X POST "$url/snapshot"
check 400 "$url/snapshot?minute=1"
if grep -Eiq '"(user_id|event_id|webpage|bucket|object_key)"|arn:aws|[0-9]{12}|X-Amz-Signature' <<<"$body"; then
  echo "Snapshot contains a restricted identifier" >&2
  exit 1
fi
echo "Ready with three advancing jobs, five raw visits and four live visits"
