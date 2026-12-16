# Monitor counts and test alerts

Start with the [local deployment](Deployment-Local.md). Use live metrics to see what the jobs are doing and DuckDB to check what actually reached S3. A minute file is final once published. Its raw recount can still change as delayed visits arrive.

## Local dashboards

`docker compose up --build -d --wait` starts everything below. Every port binds to loopback only.

| Where | What it shows |
| --- | --- |
| [Dashboard](http://localhost:8082) | The shared read-only page: latest published UTC minute, observed visits per second, raw recount, live counts and the gap over the last ten minutes, the leading postcode with its share, the top ten postcodes, duplicate, late and invalid counts, consumer lag, job states and a per-minute table. It refreshes every 15 seconds. |
| [Grafana](http://localhost:3000) | **Pipeline** opens with **Leader postcode**, a circular gauge with the leading postcode and its total, and **Top 10 postcodes**, ranked bars. Both sum published live pageviews over the time range selected in the dashboard. Below them are job health, aggregation outcomes and the raw archive. **Generator** shows the requested rate and anomaly settings, produced records, delayed visits pending in state and sink errors. |
| [Mailpit](http://localhost:8025) | Alert mail from Grafana: firing and resolved. SMTP stays on the Compose network. |
| [Prometheus](http://localhost:9090) | Flink metrics of all three jobs and the watcher's gauges. |

The aggregation job increments `postcode_pageviews` once when it creates a minute object. Replaying an existing object adds nothing. The metric has 269 full postcode labels and a fallback, `other`. [Flink's Prometheus reporter](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/metric_reporters/#prometheus) exports spaces as underscores. A scrape rule turns `EH4_3YE` back into `EH4 3YE` on the postcode label only.

The Grafana panels use `topk(N, sum by (postcode) (increase(...[$__range])))`. Prometheus estimates increases between scrapes and accounts for counter resets. DuckDB sums the stored minute rows exactly. The snapshot keeps the field name `top_districts` for clients and returns the full `postcode` on each row.

```bash
docker compose run --rm verify
docker compose logs --tail=30 watch
```

`verify` reads the startup minute from the generator's `ProbeMinute` gauge in Prometheus. It checks the exact raw payloads and sorted minute file in LocalStack and runs a DuckDB recount. The dashboard reports this minute separately under `probe` in `/snapshot` while it is in the lookback window. It excludes the probe from normal traffic totals and postcode rankings. Grafana's counters include the probe.

Every 15 seconds, `watch` downloads recent minute files and the raw arrival hours that can contain those visits. [One DuckDB query](../pageview-monitoring/src/main/java/io/pageview/monitoring/DuckChecks.java) compares the two by event minute and postcode. The dashboard includes the last ten complete minutes by default. The Prometheus checks wait one extra minute for the raw archive to refresh.

The watcher adds job states from Flink and counters from Prometheus, then writes `monitor/latest.json`. An ETag check prevents an older result from overwriting a newer one. The dashboard serves only `GET /` and `GET /snapshot` without query strings.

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
| Leader and top ten | Sum of published live counts by full postcode over that range. A rank can change as whole minutes enter and leave. Grafana initially uses 30 minutes and queries Prometheus counter increases over the selected duration. |
| Raw | DuckDB recount of unique archived visits grouped by the original event minute. The files themselves are partitioned by arrival hour. |
| Live | Counts in final minute objects. Flink admits a visit only if it arrived before the UTC minute end plus grace. |
| Gap | For published minutes, add raw minus live. Open and missing minutes have no final live count, so the displayed gap can differ from subtracting the two headline totals. Inspect the minute table for missing output. |
| Provisional | Live counts are final. The raw recount may still grow. The label stays until cutoff plus the configured delay and one extra minute. With defaults, 22:40 closes at 22:41:05 and the label clears on the first refresh after 22:44:05. Later arrivals can still be recounted. |
| Consumer lag | A separate measurement of unread backlog in records locally or iterator age in milliseconds in AWS. Zero lag and a positive historical gap can coexist. |

At 1 TPS a complete ten-minute window usually has 600 visits. A 0.1% delay rate means **0.6 delayed visits on average**, with variation across windows. For example, one local window had 600 raw and 597 live. Three visits arrived 120 seconds after their event timestamps, outside the five-second grace period. One duplicate was removed from both outputs. A postcode can lead with 36 visits over ten minutes and more than 100 over thirty. Compare the same postcode over the same UTC minutes after the snapshot refreshes.

The local watcher rebuilds the snapshot every 15 seconds. The page fetches it every 15 seconds. These two waits can add nearly 30 seconds after publication. Grafana refreshes every five seconds and its Prometheus query can differ slightly near a scrape boundary or restart. AWS uses S3 notifications plus a one-minute scheduled refresh. CloudWatch samples can take longer. Check the generated and sampled times before treating a discrepancy as a fault.

## Recount downloaded files

Use the [local export](Deployment-Local.md#inspect-the-local-s3-objects), change into the printed directory containing `raw/` and `agg/`, then run `duckdb :memory:`. Paste this [DuckDB JSON query](https://duckdb.org/docs/2.0/data/json/loading_json.html) to compare all **published** event minutes in UTC. It includes a postcode found on only one side of a published minute. It intentionally excludes an open minute or a whole missing minute, which requires a separate publication check.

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

For the [startup minute](Deployment-Local.md#verify-the-startup-minute), use the UTC time printed by `verify`. Six deliveries include one duplicate and one late visit. Expect **five raw visits, four live visits and a gap of one** across all districts. The district names depend on `SEED`.

For regular traffic, a positive difference can include late visits and rejected business data with readable fields. A negative difference can indicate raw publication lag. Recheck after refresh, then investigate a persistent deficit per postcode. SQL recounts parseable rows. The payloads alone cannot tell you the arrival time or which delivery was a duplicate.

## Local alerts and AWS equivalents

Grafana sends mail only to the local Mailpit inbox. **Action needed** gives the rule, affected job, observation, threshold and next check. For example, a duplicate spike might read “10% duplicates in 5m (limit 5%).” A missing heartbeat gives its duration. **Cleared** means the alert stopped firing. Verify fresh samples and advancing checkpoints since missing data can also clear a rule. Grafana uses query `A` for the measurement and expression `C` for the yes/no decision. Those internal references stay out of the message.

```bash
ALERT_PROFILE=demo docker compose up -d grafana
docker compose run --rm admin stop agg && sleep 75 && docker compose run --rm admin submit agg
```

Watch **Alerting** in Grafana during the stop and after catch-up. Both profiles use [the same rules](../pageview-monitoring/grafana/alerting/alerts.yaml). The [startup script](../pageview-monitoring/grafana/alerting/start.sh) sets the rate window and minimum number of deliveries. The demo uses five deliveries in one minute. Restore the default of 50 deliveries in five minutes with `ALERT_PROFILE=default docker compose up -d grafana`.

Alerts (Grafana, provisioned): duplicate and late rate above 5% (at least 50 deliveries in 5 min), three or
more invalid records or producer send failures, a job not running, checkpoint failures, repeated restarts,
sustained consumer lag, raw data unpublished for 45 s, a populated minute still pending 30 s after its cutoff,
an aggregate publish conflict and on-time visits reaching an already closed minute. Data-freshness alerts stay quiet when nothing is pending, so a finished
bounded generator is healthy.

The dashboard and alert measure late arrivals against the Kafka append deadline. The job counter
`late_visits` includes all late rejections, so these queries subtract `late_after_close_before_cutoff`.
That subset appears separately in **Aggregation outcomes**. Investigate a replay, offset reset or
backwards broker clock if it rises. The rate covers five minutes and can swing when few deliveries remain.

| Role | AWS EU-1 | Local deployment |
| --- | --- | --- |
| Data and recount | Private S3 and embedded DuckDB in a Java Lambda | LocalStack S3 and Java `watch` with the same SQL |
| Read-only dashboard | API Gateway and a separate serving Lambda | Loopback HTTP listener on port 8082 |
| Alerts | CloudWatch alarms with SNS email | Grafana, Prometheus and [Mailpit](http://localhost:8025) |
| Job diagnostics | One authenticated Flink dashboard per application | [Flink UI for all three jobs](http://localhost:8081) |

## Shared dashboard in AWS

After [deployment](Deployment-AWS.md#deploy), select `eu-west-1` in AWS and open **API Gateway → APIs → pv-eu1-dashboard → Stages → `$default`**. Use the invoke URL for the dashboard or append `/snapshot` for the JSON. The workflow keeps the URL out of its public summary. The dashboard shows the top ten and minute table. The JSON snapshot exposes `generated_at`, `jobs`, `probe`, `totals` and `top_districts`. For a fresh generator allow the late startup visit and the next CloudWatch sample to arrive before checking for 5 raw and 4 live. A restored generator can resume beyond the startup minute.

The page fetches `GET /snapshot` every 15 seconds. The monitor runs the same DuckDB query on S3 notifications for `raw/` and `agg/`, plus a one-minute schedule. It writes `monitor/latest.json` outside the trigger prefixes. Check the sample time if the page appears behind.

The monitor and the read-only dashboard use the same Java 17 Lambda package with different IAM roles. The build includes only the Linux ARM64 DuckDB native library and checks the [unpacked size limit](https://docs.aws.amazon.com/lambda/latest/dg/gettingstarted-limits.html) before deployment. Grafana, Prometheus and Mailpit run locally.

CloudWatch sends seven alarms to the confirmed SNS topic. They cover each of the three applications, monitor errors, missing monitor invocations, overdue minutes and Kinesis iterator age. A deliberate stop can trigger a job alarm after two minutes of missing uptime. Stopping all three jobs leaves the scheduled monitor and API active until destroy. Follow the [stop and restore drill](Deployment-AWS.md#stop-and-restore-one-job) and check the next stored minute after recovery.
