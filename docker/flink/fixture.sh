#!/usr/bin/env bash
set -euo pipefail

admin=/opt/pageview/flink-admin.sh
resume() {
  "$admin" submit gen || {
    echo "[fixture] resubmit failed. Run 'docker compose run --rm admin submit gen'" >&2
    exit 1
  }
}

# A failed stop could mix live traffic into the fixture minute.
"$admin" stop gen
trap resume EXIT
COMMAND=fixture java -XX:MaxRAMPercentage=50 -jar /opt/pageview/pageview-generator.jar
