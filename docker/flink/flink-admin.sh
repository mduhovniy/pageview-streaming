#!/usr/bin/env bash
# Job lifecycle for the local Flink session cluster. Each job is handled by its own id, so one can be saved,
# stopped or resubmitted while its peers keep running.
#
#   flink-admin.sh submit-all              submit all three jobs unless already running (used by `compose up`)
#   flink-admin.sh submit  raw|agg|gen     submit, resuming from the newest savepoint or retained checkpoint
#   flink-admin.sh savepoint raw|agg|gen   take a savepoint, keep running
#   flink-admin.sh stop    raw|agg|gen     stop with a savepoint (resume later with `submit`)
#   flink-admin.sh cancel  raw|agg|gen     cancel; its last checkpoint is retained
#   flink-admin.sh fresh   raw|agg|gen     forget saved state for the job (next submit starts from group offsets)
#   flink-admin.sh status
set -euo pipefail

JM="${FLINK_JOBMANAGER:-jobmanager:8081}"
DATA="${FLINK_DATA:-/flink-data}"
FLINK=/opt/flink/bin/flink

name_for() {
  case "$1" in
    raw) echo pageview-raw-stream ;;
    agg) echo pageview-postcode-agg-stream ;;
    gen) echo pageview-generator-stream ;;
    *) echo "unknown job '$1' (use raw, agg or gen)" >&2; exit 2 ;;
  esac
}

log() { echo "[flink-admin] $*"; }

wait_for_cluster() {
  local want_slots="${1:-2}"
  for _ in $(seq 1 120); do
    if overview=$(curl -fsS "http://$JM/overview" 2>/dev/null); then
      total=$(echo "$overview" | sed -n 's/.*"slots-total":\([0-9]*\).*/\1/p')
      if [ "${total:-0}" -ge "$want_slots" ]; then
        return 0
      fi
    fi
    sleep 1
  done
  log "cluster at $JM did not offer $want_slots slots"; exit 1
}

# Id of the job with this name in a non-terminal state, if any.
active_id() {
  local name="$1"
  curl -fsS "http://$JM/jobs/overview" | tr '{' '\n' \
    | grep "\"name\":\"$name\"" \
    | grep -E '"state":"(RUNNING|CREATED|INITIALIZING|RESTARTING|RECONCILING)"' \
    | sed -n 's/.*"jid":"\([0-9a-f]*\)".*/\1/p' | head -1 || true
}

# Newest restorable state for the job: its last savepoint or the newest retained checkpoint of its past runs.
resume_point() {
  local name="$1" dir="$DATA/jobs/$1" best="" best_t=0 t p
  [ -d "$dir" ] || return 0
  if [ -s "$dir/last-savepoint" ]; then
    p=$(cat "$dir/last-savepoint"); p="${p#file:}"
    if [ -f "$p/_metadata" ]; then
      best="$p"; best_t=$(stat -c %Y "$p/_metadata")
    fi
  fi
  if [ -s "$dir/job-ids" ]; then
    while read -r id; do
      for c in "$DATA/checkpoints/$id"/chk-*; do
        [ -f "$c/_metadata" ] || continue
        t=$(stat -c %Y "$c/_metadata")
        if [ "$t" -gt "$best_t" ]; then best="$c"; best_t="$t"; fi
      done
    done < "$dir/job-ids"
  fi
  [ -n "$best" ] && echo "$best"
  return 0
}

wait_running() {
  local id="$1"
  for _ in $(seq 1 90); do
    # The job's own state is the first "state" field; vertices report theirs as "status".
    state=$(curl -fsS "http://$JM/jobs/$id" | grep -o '"state":"[A-Z]*"' | head -1 | cut -d'"' -f4 || true)
    case "$state" in
      RUNNING) return 0 ;;
      FAILED|CANCELED|FINISHED) log "job $id ended in $state"; return 1 ;;
    esac
    sleep 1
  done
  log "job $id not RUNNING after 90 s"; return 1
}

submit() {
  local job="$1" name; name=$(name_for "$job")
  local id; id=$(active_id "$name")
  if [ -n "$id" ]; then
    wait_running "$id"
    log "$name already running as $id"
    return 0
  fi
  # Preserve saved-state pointers on volumes created before the generator job acquired the -stream suffix.
  if [[ "$job" == gen && ! -e "$DATA/jobs/$name" && -d "$DATA/jobs/${name%-stream}" ]]; then
    mv "$DATA/jobs/${name%-stream}" "$DATA/jobs/$name"
  fi
  mkdir -p "$DATA/jobs/$name"
  local args=(run -d -m "$JM")
  local rp=""
  if [ "${RESUME:-true}" = "true" ]; then rp=$(resume_point "$name"); fi
  if [ -n "$rp" ]; then
    log "$name resuming from $rp"
    args+=(-s "file://$rp")
  else
    log "$name starting without saved state"
  fi
  out=$("$FLINK" "${args[@]}" "/opt/flink/usrlib/$name.jar" 2>&1) || { echo "$out"; exit 1; }
  id=$(echo "$out" | sed -n 's/.*JobID \([0-9a-f]*\).*/\1/p' | tail -1)
  [ -n "$id" ] || { echo "$out"; exit 1; }
  echo "$id" >> "$DATA/jobs/$name/job-ids"
  wait_running "$id"
  log "$name RUNNING as $id"
}

savepoint_cmd() {
  local mode="$1" job="$2" name id out path
  name=$(name_for "$job"); id=$(active_id "$name")
  [ -n "$id" ] || { log "$name is not running"; exit 1; }
  mkdir -p "$DATA/jobs/$name" "$DATA/savepoints/$name"
  if [ "$mode" = stop ]; then
    out=$("$FLINK" stop -m "$JM" -p "file://$DATA/savepoints/$name" "$id" 2>&1)
  else
    out=$("$FLINK" savepoint -m "$JM" "$id" "file://$DATA/savepoints/$name" 2>&1)
  fi
  path=$(echo "$out" | grep -o 'file:[^ ]*' | tail -1)
  [ -n "$path" ] || { echo "$out"; exit 1; }
  echo "$path" > "$DATA/jobs/$name/last-savepoint"
  log "$name $mode savepoint: $path"
}

case "${1:-status}" in
  submit-all)
    # Consumers first, so the generator's first records are read from the start of their stream.
    wait_for_cluster 3
    submit raw
    submit agg
    submit gen
    ;;
  submit)    wait_for_cluster 1; submit "${2:?job}" ;;
  savepoint) savepoint_cmd savepoint "${2:?job}" ;;
  stop)      savepoint_cmd stop "${2:?job}" ;;
  cancel)
    name=$(name_for "${2:?job}"); id=$(active_id "$name")
    [ -n "$id" ] || { log "$name is not running"; exit 1; }
    "$FLINK" cancel -m "$JM" "$id"
    ;;
  fresh)
    name=$(name_for "${2:?job}")
    rm -rf "$DATA/jobs/$name"
    log "$name saved-state pointers removed"
    ;;
  status)
    curl -fsS "http://$JM/jobs/overview" | tr '{' '\n' | grep '"jid"' \
      | sed -n 's/.*"jid":"\([0-9a-f]*\)","name":"\([^"]*\)".*"state":"\([A-Z]*\)".*/\2  \3  \1/p'
    ;;
  *) sed -n '2,11p' "$0"; exit 2 ;;
esac
