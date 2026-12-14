import sys
from delivery_metrics import AGG, GEN, OP, RAW, by_job, consumer_lag, delivery_rate, missed_cutoff

OUT = sys.argv[1]
# usage: gen_alerts.py <out-dir> <window> <min-deliveries> <label>
W = sys.argv[2]
MIN = sys.argv[3]
PROFILE = sys.argv[4]

def above_five_percent(numerator):
    total = by_job("business_deliveries", W)
    return f'({delivery_rate(numerator, W)} > 0.05) and ({total} >= {MIN})'

rules = [
  ("pv-duplicate-rate", "Duplicate rate above 5%", "warning",
   above_five_percent(by_job("duplicates", W)),
   "0s", "More than 5% of business deliveries to the aggregation job repeated an event_id."),
  ("pv-late-rate", "Late rate above 5%", "warning",
   above_five_percent(missed_cutoff(W)),
   "0s", "More than 5% of business deliveries missed minuteEnd + grace. Consider a longer GRACE_SECONDS."),
  ("pv-closed-on-time", "On-time visits reached a closed minute", "warning",
   f'{by_job("late_after_close_before_cutoff", W)} > 0', "0s",
   "Check for an offset reset, replay or backwards arrival clock before changing the grace period."),
  ("pv-invalid", "Invalid records", "warning",
   f'increase({OP}invalid_records{{{AGG}}}[{W}]) >= 3', "0s", "At least three values failed validation."),
  ("pv-send-failures", "Generator sink errors", "warning",
   f'(sum(increase({OP}numRecordsSendErrors{{{GEN}}}[{W}])) or sum(increase({OP}numRecordsOutErrors{{{GEN}}}[{W}]))) >= 3',
   "0s", "At least three records were not accepted by the stream. The sink retries; consumers deduplicate."),
  ("pv-generator-job-absent", "Generator job not running", "critical",
   f'absent(flink_jobmanager_job_uptime{{{GEN}}})', "30s", "The live generator job is not running. Progress stops too."),
  ("pv-raw-job-absent", "Raw job not running", "critical",
   f'absent(flink_jobmanager_job_uptime{{{RAW}}})', "30s", "The raw archive job is not running."),
  ("pv-agg-job-absent", "Postcode job not running", "critical",
   f'absent(flink_jobmanager_job_uptime{{{AGG}}})', "30s", "The postcode aggregation job is not running."),
  ("pv-checkpoint-failures", "Checkpoint failures", "critical",
   f'increase(flink_jobmanager_job_numberOfFailedCheckpoints[{W}]) >= 2', "0s", "Consecutive checkpoint failures."),
  ("pv-restarts", "Repeated job restarts", "critical",
   f'increase(flink_jobmanager_job_numRestarts[{W}]) >= 3', "0s",
   "A job restarted repeatedly, for example because S3 writes cannot be confirmed."),
  ("pv-consumer-lag", "Sustained consumer lag", "warning",
   f'({consumer_lag()}) > 100', "2m", "A job is falling behind the stream."),
  ("pv-raw-freshness", "Raw data unpublished for 45 s", "warning",
   f'{OP}raw_unpublished_age_ms{{{RAW}}} > 45000', "0s", "Changed raw data has waited more than 45 s for its snapshot."),
  ("pv-minute-freshness", "Minute pending 30 s after cutoff", "warning",
   f'{OP}pending_minute_overdue_ms{{{AGG}}} > 30000', "0s",
   "A populated minute is still unpublished 30 s after minuteEnd + grace. Stream time may have stalled."),
  ("pv-publish-conflict", "Minute object conflict", "critical",
   f'increase({OP}minute_publish_conflicts{{{AGG}}}[{W}]) > 0', "0s",
   "A replay produced different counts for an existing minute. The original object was kept for diagnosis."),
]
# Query A holds the measurement. Threshold C is just a boolean.
percent = "{{ with $values.A }}{{ humanizePercentage .Value }}{{ else }}Unknown{{ end }}"
count = '{{ with $values.A }}{{ printf "%.1f" .Value }}{{ else }}Unknown{{ end }}'
age = '{{ with $values.A }}{{ printf "%.0f" .Value }} ms{{ else }}unknown{{ end }}'
observations = {
    "pv-duplicate-rate": (f"{percent} duplicates in {W} (limit 5%).", "Check producer retries and repeated event IDs."),
    "pv-late-rate": (f"{percent} late in {W} (limit 5%).", "Compare the generator delay with the grace period."),
    "pv-closed-on-time": (f"{count} visits in {W}.", "Check consumer offsets and the broker clock."),
    "pv-invalid": (f"{count} invalid deliveries in {W}.", "Check the event schema and timestamps."),
    "pv-send-failures": (f"{count} send errors in {W}.", "Inspect generator logs and Kafka availability."),
    "pv-generator-job-absent": ("No generator heartbeat for 30 seconds.", "Check the generator in Flink. Restore it if stopped."),
    "pv-raw-job-absent": ("No raw job heartbeat for 30 seconds.", "Check the raw job and its latest checkpoint in Flink."),
    "pv-agg-job-absent": ("No aggregation heartbeat for 30 seconds.", "Check the aggregation job and restore its savepoint if stopped."),
    "pv-checkpoint-failures": (f"{count} failed checkpoints in {W}.", "Check the last checkpoint failure in Flink."),
    "pv-restarts": (f"{count} restarts in {W}.", "Open job exceptions in Flink and check storage access."),
    "pv-consumer-lag": (f"{count} records behind (limit 100 for 2 minutes).", "Compare consumer throughput with the generator rate."),
    "pv-raw-freshness": (f"Oldest pending write is {age} old.", "Check raw job checkpoints and S3 writes."),
    "pv-minute-freshness": (f"The minute is {age} past its deadline.", "Check generator progress and aggregation checkpoints."),
    "pv-publish-conflict": (f"{count} conflicting writes in {W}.", "Compare the original minute with the replay before retrying."),
}

lines = [f"# Generated by gen_alerts.py ({PROFILE} profile: window {W}, at least {MIN} deliveries). Do not edit.",
         "apiVersion: 1", "groups:", "  - orgId: 1", "    name: pageview-pipeline", "    folder: Pageview streaming",
         "    interval: 10s", "    rules:"]
for uid, title, sev, expr, dur, summary in rules:
    observed, action = observations[uid]
    lines += [
      f"      - uid: {uid}", f"        title: {title}", "        condition: C", "        data:",
      "          - refId: A", "            relativeTimeRange: {from: 600, to: 0}", "            datasourceUid: prometheus",
      "            model:", "              refId: A", "              instant: true",
      "              expr: '" + expr.replace("'", "''") + "'",
      "          - refId: C", "            datasourceUid: __expr__", "            model:", "              refId: C",
      "              type: threshold", "              expression: A",
      "              conditions:", "                - evaluator: {type: gt, params: [0]}",
      "        noDataState: OK", "        execErrState: Error", f"        for: {dur}",
      f"        labels: {{severity: {sev}}}",
      "        annotations:", f'          summary: "{summary}"',
      f"          observed: '{observed}'", f"          action: '{action}'"]

# Keep alert mail inside Compose. A missing series can also resolve a rule.
lines += """contactPoints:
  - orgId: 1
    name: local-mailpit
    receivers:
      - uid: pv-mailpit
        type: email
        settings:
          addresses: oncall@pageview.local
          singleEmail: true
          subject: '{{ if .Alerts.Firing }}Action needed{{ else }}Cleared{{ end }} | {{ .CommonLabels.alertname }} | Local pageviews'
          message: |-
            {{ range .Alerts.Firing -}}
            {{ .Labels.severity }} | {{ .Labels.alertname }}
            {{ with .Labels.job_name }}Job {{ . }}
            {{ end }}{{ with .Annotations.observed }}{{ . }}{{ else }}Grafana could not evaluate the rule. Check Prometheus.{{ end }}
            {{ .Annotations.summary }}
            {{ .Annotations.action }}
            {{ end -}}
            {{ range .Alerts.Resolved -}}
            Cleared | {{ .Labels.alertname }}
            {{ with .Labels.job_name }}Job {{ . }}
            {{ end }}The rule is no longer firing. Verify fresh samples and job progress before closing the incident.
            {{ end -}}
            Flink http://localhost:8081
            Grafana http://localhost:3000/alerting/list
        disableResolveMessage: false
policies:
  - orgId: 1
    receiver: local-mailpit
    group_by: [alertname]
    group_wait: 10s
    group_interval: 1m
    repeat_interval: 4h""".splitlines()
import os
os.makedirs(OUT, exist_ok=True)
open(f"{OUT}/alerts.yaml", "w").write("\n".join(lines) + "\n")
print("ok", len(rules))
