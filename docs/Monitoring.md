# Monitor counts and test alerts

Start with the [local deployment](Local-Deployment.md). Use live metrics to see what the jobs are doing and DuckDB to check what actually reached S3. A minute file is final once published. Its raw recount can still change as delayed visits arrive.

## What works locally today

`docker compose up --build -d --wait` starts everything below. Every port binds to loopback only.

| Where | What it shows |
| --- | --- |
| [Dashboard](http://localhost:8082) | The shared read-only page: latest published UTC minute, observed visits per second, raw recount, live counts and the gap over the last ten minutes, the leading postcode with its share, the top ten postcodes, duplicate, late and invalid counts, consumer lag, job states and a per-minute table. It refreshes every 15 seconds. |
| [Grafana](http://localhost:3000) | **Pipeline** opens with **Leader postcode**, a circular gauge with the top district and its total, and **Top 10 postcodes**, ranked bars. Both sum published live pageviews over the time range selected in the dashboard. Below them are job health, aggregation outcomes and the raw archive. **Generator** shows the requested rate and anomaly settings, produced records, delayed visits pending in state and sink errors. |
| [Mailpit](http://localhost:8025) | Alert mail from Grafana: firing and resolved. SMTP stays on the Compose network. |
| [Prometheus](http://localhost:9090) | Flink metrics of all three jobs and the watcher's gauges. |

The postcode panels read `postcode_pageviews`, a per-district counter the aggregation job increases when it first publishes a minute object. A replayed minute is not counted twice. Labels are limited to the 269 catalogue districts plus `other`, so arbitrary payload text never becomes a label. The panels use `topk(N, sum by (postcode) (increase(...[$__range])))`. The counter starts at zero when the aggregation job restarts. `increase` absorbs that, but the totals are approximate around a restart. The dashboard's DuckDB numbers are exact.

```bash
docker compose run --rm verify
docker compose logs --tail=30 watch
```

`verify` reads the startup minute from the generator's `ProbeMinute` gauge in Prometheus. It checks the exact raw payloads and sorted minute file in LocalStack and runs a DuckDB recount. The dashboard reports this minute separately under `probe` in `/snapshot` while it is in the lookback window. It excludes the probe from normal traffic totals and postcode rankings. Grafana's counters include the probe.

The `watch` service runs every 15 seconds. It recounts recently closed minutes for Prometheus. It also builds the snapshot from the minute objects of the last ten minutes, the raw arrival hours that can hold their visits, Flink REST job states and Prometheus counters. It publishes the snapshot to `monitor/latest.json` (ETag-guarded, never older than the visible one). It serves `GET /` and `GET /snapshot` and rejects every other path, method and query string.

Snapshot states: `ok`, `idle` (no traffic, jobs running), `degraded` (a job is not running, or a populated minute is missing 30 s after its cutoff), `stale` (no minute published for three minutes while traffic exists) and `unknown` (storage could not be read). A value that could not be read is `null` and shown as unknown, never as zero. Published minutes stay `provisional` until delayed visits can no longer change their raw recount: cutoff plus `LATE_DELAY_MINUTES` plus one minute.

To see an alert and its recovery, stop the generator with a savepoint and resubmit it:

```bash
docker compose run --rm admin stop gen     # dashboard: degraded; Mailpit: "Generator job not running" within a minute
docker compose run --rm admin submit gen   # resumes from the savepoint; a resolved mail follows
```

| Prometheus expression | Interpretation |
| --- | --- |
| `watch_last_minute_rows` | Postcode rows in the last checked minute |
| `watch_last_minute_raw_minus_live` | Archived count minus live count for that minute |
| `time() - watch_last_run_timestamp_seconds` | Age in seconds of the last successful round |
| `watch_snapshot_errors_total` | Snapshot rounds that failed; the previous snapshot stays visible and ages |

## Why the counts differ

Use **Last 10 minutes** in Grafana for the default [DuckDB view](http://localhost:8082). Check the UTC range at the top of the page before comparing a postcode.

| Display | Meaning |
| --- | --- |
| Lookback | The preceding ten complete UTC event minutes by default. At 22:49:31 this includes 22:39:00 through 22:48:59. With long delays or grace the dashboard expands this range to the larger of the configured history, delay plus five minutes, or rounded-up grace plus five minutes. |
| Leader and top ten | Sum of published live counts by district over that range. A rank can change as whole minutes enter and leave. Grafana initially uses 30 minutes and queries Prometheus counter increases over the selected duration. |
| Raw | DuckDB recount of unique archived visits grouped by the original event minute. The files themselves are partitioned by arrival hour. |
| Live | Counts in final minute objects. Flink admits a visit only if it arrived before the UTC minute end plus grace. |
| Gap | For published minutes, add raw minus live. Open and missing minutes have no final live count, so the displayed gap can differ from subtracting the two headline totals. Inspect the minute table for missing output. |
| Provisional | Live counts are final. The raw recount may still grow. The label stays until cutoff plus the configured delay and one extra minute. With defaults, 22:40 closes at 22:41:05 and the label clears on the first refresh after 22:44:05. Later arrivals can still be recounted. |
| Consumer lag | A separate measurement of unread backlog in records locally or iterator age in milliseconds in AWS. Zero lag and a positive historical gap can coexist. |

At 1 TPS a complete ten-minute window usually has 600 visits. A 0.1% delay rate means **0.6 delayed visits on average**, with variation across windows. For example, one local window had 600 raw and 597 live. Three visits arrived 120 seconds after their event timestamps, outside the five-second grace period. One duplicate was removed from both outputs. For the same end time a district had 36 visits over ten minutes and 117 over thirty. The Grafana query and DuckDB recount matched when both used the same interval.

The local watcher rebuilds the snapshot every 15 seconds. The page fetches it every 15 seconds. These two waits can add nearly 30 seconds after publication. Grafana refreshes every five seconds and its Prometheus query can differ slightly near a scrape boundary or restart. AWS uses S3 notifications plus a one-minute scheduled refresh. CloudWatch samples can take longer. Check the generated and sampled times before treating a discrepancy as a fault.

## Recount downloaded files

Use the [local export](Local-Deployment.md#inspect-the-local-s3-objects), change into the printed directory containing `raw/` and `agg/`, then run `duckdb :memory:`. Paste this [DuckDB JSON query](https://duckdb.org/docs/2.0/data/json/loading_json.html) to compare all **published** event minutes in UTC. It includes a postcode found on only one side of a published minute. It intentionally excludes an open minute or a whole missing minute, which requires a separate publication check.

```sql
SET TimeZone = 'UTC';
WITH live AS (
  SELECT window_start::TIMESTAMPTZ AS minute_utc, postcode,
         sum(pageviews) AS live_views
  FROM read_ndjson('agg/**/*.ndjson', hive_partitioning = false,
       columns = {window_start: 'VARCHAR', postcode: 'VARCHAR', pageviews: 'BIGINT'})
  GROUP BY 1, 2
), archived AS (
  SELECT date_trunc('minute', to_timestamp("timestamp")) AS minute_utc,
         postcode, count(*) AS raw_views
  FROM read_ndjson('raw/**/*.ndjson', hive_partitioning = false,
       columns = {timestamp: 'BIGINT', postcode: 'VARCHAR'}, ignore_errors = true)
  WHERE postcode IS NOT NULL AND "timestamp" IS NOT NULL
  GROUP BY 1, 2
)
SELECT minute_utc, postcode, coalesce(raw_views, 0) AS raw_views,
       coalesce(live_views, 0) AS live_views,
       coalesce(raw_views, 0) - coalesce(live_views, 0) AS gap
FROM archived FULL OUTER JOIN live USING (minute_utc, postcode)
WHERE minute_utc IN (SELECT minute_utc FROM live)
ORDER BY minute_utc, postcode;
```

For the [startup minute](Local-Deployment.md#verify-the-startup-minute), use the UTC time printed by `verify`. Six deliveries include one duplicate and one late visit. Expect **five raw visits, four live visits and a gap of one** across all districts. The district names depend on `SEED`.

For regular traffic, a positive difference can include late visits and rejected business data with readable fields. A negative difference can indicate raw publication lag. Recheck after refresh, then investigate a persistent deficit per postcode. SQL recounts parseable rows. The payloads alone cannot tell you the arrival time or which delivery was a duplicate.

## Local alerts and AWS equivalents

Grafana sends mail only to the local Mailpit inbox. **Action needed** gives the rule, affected job, observation, threshold and next check. For example, a duplicate spike might read “10% duplicates in 5m (limit 5%).” A missing heartbeat gives its duration. **Cleared** means the alert stopped firing. Verify fresh samples and advancing checkpoints since missing data can also clear a rule. Grafana uses query `A` for the measurement and expression `C` for the yes/no decision. Those internal references stay out of the message.

In EU-1 the standard CloudWatch email includes the alarm description, threshold and state change. The failure alarm points to Step Functions, the destroy worker and the run receipt. An `OK` transition means no new failures in the evaluation period. Only the receipt, empty inventory and released lease establish cleanup.

```bash
ALERT_PROFILE=demo docker compose up -d grafana
scripts/demo-independent-restart.sh 75 agg
```

Watch **Alerting** in Grafana during the stop and after catch-up. The demo profile shortens the rate window to one minute with at least five deliveries. Restore the default with `ALERT_PROFILE=default docker compose up -d grafana`.

Alerts (Grafana, provisioned): duplicate and late rate above 5% (at least 50 deliveries in 5 min), three or
more invalid records or producer send failures, a job not running, checkpoint failures, repeated restarts,
sustained consumer lag, raw data unpublished for 45 s, a populated minute still pending 30 s after its cutoff,
an aggregate publish conflict and on-time visits reaching an already closed minute. Data-freshness alerts stay quiet when nothing is pending, so a finished
bounded generator is healthy.

The dashboard and alert measure late arrivals against the Kafka append deadline. The job counter
`late_visits` includes all late rejections, so these queries subtract `late_after_close_before_cutoff`.
That subset appears separately in **Aggregation outcomes**. Investigate a replay, offset reset or
backwards broker clock if it rises. The rate covers five minutes and can swing when few deliveries remain.

| Role | AWS demo | Local deployment |
| --- | --- | --- |
| Data and recount | Private S3 and embedded DuckDB in a Java Lambda | LocalStack S3 and Java `watch` with the same SQL |
| Read-only dashboard | API Gateway and a separate serving Lambda | Loopback HTTP listener on port 8082 |
| Alerts | CloudWatch alarms with SNS email | Grafana, Prometheus and [Mailpit](http://localhost:8025) |
| Job diagnostics | One authenticated Flink dashboard per application | [Flink UI for all three jobs](http://localhost:8081) |

## Shared dashboard in AWS

Show the same aggregate page as on the laptop. Open the temporary HTTPS link from the private Actions summary. The static page uses `GET /` and `GET /snapshot`. A public request can read only the sanitized snapshot. It cannot trigger DuckDB queries. Keep the three [Flink dashboards](https://docs.aws.amazon.com/managed-flink/latest/java/how-dashboard.html) in private operator tabs. Control jobs from the service console.

The [Grafana panels](../pageview-monitoring/grafana/dashboards/pipeline.json) use local PromQL and per-postcode counters. Reusing them in AWS would require compatible telemetry or rewritten queries. [Managed Grafana authentication](https://docs.aws.amazon.com/grafana/latest/userguide/authentication-in-AMG.html) and [workspace licensing](https://aws.amazon.com/grafana/pricing/) are additional dependencies for a short public demonstration.

The monitor runs on creation of `raw/` and `agg/` objects and on a one-minute schedule. It reads bounded files into temporary storage, runs DuckDB, removes the files and uses conditional writes to publish `monitor/latest.json` outside the trigger prefixes. A failed recount preserves the previous snapshot and raises a Lambda error. After three minutes without a fresh result the page marks it stale. The startup minute appears separately once its CloudWatch marker is available and is excluded from published visit totals and rankings.

The monitor and dashboard use the same ARM64 deployment JAR and different roles. The build retains the Linux ARM64 DuckDB native library and checks the [250 MiB unpacked Lambda limit](https://docs.aws.amazon.com/lambda/latest/dg/gettingstarted-limits.html). A reviewed build measured about 111 MiB unpacked. The general-purpose JAR contains additional platform binaries and exceeds the limit. Confirm cold-start time and peak memory on the first deployment.

### Alert drill and recovery

Seven run alarms cover three application health signals, monitor failures, missing monitor invocations, overdue windows and stream iterator age. A durable alarm watches failed controller executions. Confirm the SNS subscription separately from the budget recipient. The aggregation application publishes [custom metrics](https://docs.aws.amazon.com/managed-flink/latest/java/monitoring-metrics-custom.html) for duplicates, late and invalid deliveries. Counts can reset on recovery. Missing measurements display as unknown. An expected raw/live gap alone is not an alarm.

Follow the [AWS stop and restore drill](AWS-Deployment.md#stop-and-restore-one-job). Expect raw growth, aggregation outage, backlog replay, a fresh checked minute and a recovery notification. Record transition times and any unexplained discrepancy. The first rollout verified alarm and recovery transitions to SNS. Check actual job metrics and inbox delivery in the timed drill.
