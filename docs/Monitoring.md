# Monitor counts and test alerts

Use the [local stack](Deployment-Local.md) to compare what Flink processed with what reached storage. A published minute is final. Its raw count can still grow.

## Local dashboards

| Open | What to check |
| --- | --- |
| [Counts](http://localhost:8082) and [snapshot](http://localhost:8082/snapshot) | Published minutes, archived visits, gap, leading full postcodes, job health and consumer lag. The page refreshes every 15 seconds. |
| [Flink](http://localhost:8081) | Job IDs, checkpoint history, watermarks and backpressure. Check each task when looking for skew. |
| [Grafana](http://localhost:3000) | **Pipeline** shows postcode rankings, consumer health, freshness and recount cost. **Generator** shows the requested and actual rates, pending deliveries and sink errors. |
| [Prometheus](http://localhost:9090) and [Mailpit](http://localhost:8025) | Samples behind the alerts, plus firing and resolved mail. SMTP stays inside Docker. |

Grafana estimates counts from increases in `postcode_pageviews` over the selected time range. The default range is 30 minutes. A scrape rule restores spaces in postcode labels. The job limits labels to 1,000 postcodes plus `other`. The counts page uses stored rows and defaults to the last ten complete UTC minutes. Check both time ranges before comparing rankings.

## Verify end to end

Run `docker compose run --rm -T verify` against the running stack. This [Kafka probe](../pageview-monitoring/src/main/java/io/pageview/monitoring/ProbeVerifier.java) can run alongside the generator. Its visits appear in the dashboard.

1. Send four visits for `ZZ99 9ZZ` and retry the first with the same event ID and bytes.
2. After the minute ends plus grace, send a visit for `ZZ99 9ZY` to each partition. These visits advance event time even at low traffic.
3. Check for one committed aggregate part with **four** visits for `ZZ99 9ZZ`.
4. Send a fifth distinct visit for the closed minute. Check that the original bytes for all **five** visits appear exactly once in Parquet under the event hour. Check the live result is still four.

Expect `RESULT: PASS`. Allow about two minutes. The default `VERIFY_TIMEOUT_SECONDS` is grace plus 420 seconds. Before sending, the verifier allows for the selected minute to end, grace, one second and 150 seconds for commits. A slow listing or download consumes the same deadline as polling. A result arriving after the deadline fails the check.

## Recount finished parts

[DuckChecks](../pageview-monitoring/src/main/java/io/pageview/monitoring/DuckChecks.java) lists the event hours overlapping the lookback on each refresh. It includes finished `raw/date=*/hour=*/partition=*/part-*.parquet` and `agg/date=*/hour=*/minute=*/part-*.ndjson` files. This catches late parts in the previous hour. It skips invalid and in-progress objects.

1. Reuse counts from `monitor/part-counts.json` when the key and ETag match.
2. Read small aggregate parts first, then new raw parts newest first. Download each whole object to temporary storage. DuckDB reads only `timestamp` and `postcode` from Parquet. Delete the temporary file after counting.
3. Save the cache and drop entries for parts outside the listing. Publish `monitor/latest.json` only after a complete recount. Conditional writes protect the cache and snapshot against concurrent updates.

| Refresh setting | Local watcher | AWS monitor |
| --- | --- | --- |
| Interval | 15 seconds | One minute |
| Fetch budget | 1 GiB or 60 seconds | 256 MiB or 30 seconds |
| Runtime | Java container | Java 17 ARM64 Lambda, 2 GiB memory, 1 GiB temporary disk, 60-second timeout |

The budget is checked between downloads. The first unseen part can exceed it so a rebuild can make progress. While `catching_up` the last complete snapshot stays visible and ages. A warm refresh still lists objects and reads metadata and cache data. It downloads zero **data parts** when nothing changed.

Inspect private `monitor/status.json` for `ok`, `catching_up` or `failed`, the failed stage and error, parts listed and fetched, bytes, duration, heap, temporary space and snapshot age. The dashboard serves neither the cache nor this status file.

## Why the counts differ

The [snapshot](../pageview-monitoring/src/main/java/io/pageview/monitoring/snapshot/SnapshotBuilder.java) uses ten complete UTC minutes by default. Longer delays or grace expand the range to at least the larger of the delay and the rounded-up grace in minutes, plus five minutes.

| Field | Interpretation |
| --- | --- |
| Raw | Archived rows after ten-minute per-ID deduplication. The newest minute can lag live until a 60-second checkpoint. |
| Live | Final event-time count. A later arrival can increase raw without changing live. Future timestamps rejected by aggregation can also produce a gap. |
| Gap | Sum of raw minus live for unambiguous published minutes only. Subtracting the headline totals can include other raw minutes. |
| Provisional | Wait for the configured delay, a raw checkpoint and one extra minute after cutoff. With defaults, 10:04 closes around 10:05:05 and settles around 10:09:05. Longer delays are still possible. |
| Conflict | More than one part claims a minute. Keep raw visible and exclude that minute from live totals, gap, latest result and rankings. |
| Lag | Kafka backlog in records locally or Kinesis iterator age in milliseconds. Zero lag can coexist with a historical gap. |

A populated minute is normally `open` until 30 seconds after its cutoff, then `missing` if there is no result. After three minutes without recent traffic beyond the cutoff, trailing windows can stay open because there are no later events to move the watermark. The dashboard then shows `idle` if the jobs are healthy. An earlier hole, conflict or stopped job can still make it `degraded`. With continuing traffic and no timely result it reports `stale`. Unavailable measurements remain unknown.

## Recount downloaded files

[Export the local objects](Deployment-Local.md#inspect-the-local-s3-objects). From the directory containing `raw/` and `agg/` run `duckdb :memory:`. This query compares postcodes present on either side of a published minute. It excludes missing and conflicting results.

```sql
SET TimeZone = 'UTC';
WITH parts AS (
  SELECT window_start::TIMESTAMPTZ AS minute_utc, postcode, pageviews, filename
  FROM read_ndjson('agg/date=*/hour=*/minute=*/part-*.ndjson',
       filename = true, hive_partitioning = false,
       columns = {window_start: 'VARCHAR', postcode: 'VARCHAR', pageviews: 'BIGINT'})
), published AS (
  SELECT minute_utc FROM parts GROUP BY minute_utc HAVING count(DISTINCT filename) = 1
), live AS (
  SELECT minute_utc, postcode, sum(pageviews) AS live_views
  FROM parts JOIN published USING (minute_utc)
  GROUP BY 1, 2
), archived AS (
  SELECT date_trunc('minute', to_timestamp("timestamp")) AS minute_utc,
         postcode, count(*) AS raw_views
  FROM read_parquet('raw/date=*/hour=*/partition=*/part-*.parquet', hive_partitioning = false)
  GROUP BY 1, 2
)
SELECT minute_utc, postcode, coalesce(raw_views, 0) AS raw_views,
       coalesce(live_views, 0) AS live_views,
       coalesce(raw_views, 0) - coalesce(live_views, 0) AS gap
FROM archived FULL OUTER JOIN live USING (minute_utc, postcode)
WHERE minute_utc IN (SELECT minute_utc FROM published)
ORDER BY minute_utc, postcode;
```

Filter on `postcode = 'ZZ99 9ZZ'` for the probe. Expect five raw visits and four live. For valid JSON, `decode(original)` shows the archived text. Recheck a negative gap after the next raw checkpoint before investigating a shortfall.

## Local alerts and AWS equivalents

The [13 Grafana rules](../pageview-monitoring/grafana/alerting/alerts.yaml) cover the following conditions.

- Duplicate or late rate above 5% with at least 50 deliveries in five minutes, three or more invalid records across source tasks, or producer failures.
- Missing uptime for any of the three jobs for 30 seconds, at least two failed checkpoints, three restarts or consumer lag above 100 for two minutes.
- `raw_uncommitted_age_ms` above 180 seconds, including a missing first commit. An old part also triggers if `watch_newest_raw_part_age_seconds` exceeds 180 and the raw input rate was positive at every 15-second step for three minutes. Missing samples break this test after a restart.
- `minute_overdue_ms` above 120 seconds after grace with recent accepted visits, or `watch_conflict_minutes` above zero.

To test delivery, stop one job with a savepoint, check Mailpit, then resume it. Check that checkpoints advance after recovery. Missing metrics can also clear an alert.

```bash
docker compose run --rm admin stop gen
# Wait for the missing-job email in Mailpit.
docker compose run --rm admin submit gen
```

For a shorter rate window use `ALERT_PROFILE=demo docker compose up -d grafana`. This requires five deliveries in one minute. Restore the defaults with `ALERT_PROFILE=default docker compose up -d grafana`. Run `docker compose run --rm --no-deps -T rules` to replay the [alert test cases](../pageview-monitoring/grafana/alerting/rules-test.yaml).

## Shared dashboard in AWS

After [deployment](Deployment-AWS.md#deploy), open **API Gateway → APIs → pv-eu1-dashboard → Stages → `$default`** in Ireland. The public routes are `GET /` and `GET /snapshot`. The snapshot includes `generated_at`, `jobs`, `counters`, `totals`, `series` and `top_districts`. Each ranking contains a full postcode. Check sample times because CloudWatch and the monitor update independently.

Two functions share a [size-checked Lambda JAR](../scripts/check-lambda.py) with different roles. Only the monitor runs DuckDB. The serving function can read only the latest snapshot. [Seven CloudWatch alarms](../infra/aws/monitoring.tf) send SNS email for the three application uptimes, errors or missing monitor invocations, iterator age over 120 seconds and overdue minute closing over 120 seconds with incoming records.

A deliberate [stop and restore](Deployment-AWS.md#stop-and-restore-one-job) can trigger a missing-uptime alarm. Stopping all jobs leaves the stream, scheduled monitor and API in place. [Destroy the workload](Deployment-AWS.md#after-destroy) when finished.
