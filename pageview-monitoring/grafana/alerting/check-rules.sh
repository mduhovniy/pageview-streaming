#!/bin/sh
# Checks the Grafana alert queries with promtool. Each rule's query becomes a Prometheus alerting rule with the
# default profile filled in (as start.sh does), then rules-test.yaml replays series against those rules.
# Grafana fires a rule when its query returns a positive value; every query here returns only positive values
# when it should fire, so a returned series is a firing alert in both.
#
#   docker compose run --rm rules
set -eu
here=$(cd "$(dirname "$0")" && pwd)
out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT

sed -e 's/@window@/5m/g' -e 's/@minimum@/50/g' "$here/alerts.yaml" | awk '
  function flush() {
    if (uid != "" && expr != "") {
      printf "      - alert: %s\n        expr: |-\n          %s\n        for: %s\n", uid, expr, (forv == "" ? "0s" : forv)
    }
    uid = ""; expr = ""; forv = ""
  }
  BEGIN { print "groups:\n  - name: pageview-pipeline\n    interval: 10s\n    rules:" }
  folding {
    if ($0 ~ /^                [^ ]/) { line = $0; sub(/^ +/, "", line); expr = expr (expr == "" ? "" : " ") line; next }
    folding = 0
  }
  /^      - uid: /             { flush(); uid = $3; next }
  /^              expr: >-$/   { folding = 1; next }
  /^              expr: '\''/  { line = $0; sub(/^              expr: '\''/, "", line); sub(/'\''$/, "", line); expr = line; next }
  /^        for: /             { forv = $2; next }
  END { flush() }
' > "$out/rules.yaml"

cp "$here/rules-test.yaml" "$out/"
promtool check rules "$out/rules.yaml"
promtool check config "$here/../../prometheus/prometheus.yml"
promtool test rules "$out/rules-test.yaml"
