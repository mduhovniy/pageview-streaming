#!/bin/sh
set -eu

# Grafana does not expand environment variables inside alert queries.
case "$ALERT_PROFILE" in
  default) window=5m; minimum=50 ;;
  demo)    window=1m; minimum=5 ;;
  *) echo "ALERT_PROFILE must be default or demo" >&2; exit 1 ;;
esac

sed -e "s/@window@/$window/g" -e "s/@minimum@/$minimum/g" /opt/alerts/alerts.yaml \
  > "$GF_PATHS_PROVISIONING/alerting/alerts.yaml"
exec /run.sh "$@"
