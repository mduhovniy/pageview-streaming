# Pageview architecture

## Target topology

Each environment runs the same three logical jobs at parallelism one with normal slot sharing. The generator writes to the selected stream. Two independent consumers each see every delivery. A stopped aggregation job leaves the archive running.

```mermaid
flowchart LR
    G["Flink generator"] --> S["Kafka locally or Kinesis in Ireland"]
    S --> R["Flink raw archive"]
    S --> A["Flink postcode counts"]
    R -->|raw/| B["Private S3 or LocalStack"]
    A -->|agg/| B
    B --> D["DuckDB recount"]
    D --> N["Read-only dashboard snapshot"]
    H["Job and delivery metrics"] --> N
    H --> E["Grafana alerts or CloudWatch and SNS"]
```

The local cluster gives each job one slot. In Ireland each job runs in a separate application. The Kafka path has passed the local fixture. The Kinesis path has passed adapter tests and awaits a managed run.

| Module | Responsibility |
| --- | --- |
| `pageview-common` | Event contract, transport envelopes, source positions, deduplication and conditional storage writes |
| `pageview-generator-stream` | Continuous rate-limited Flink source and Kafka or Kinesis sink |
| `pageview-generator` | Local Kafka topic setup, six-delivery fixture and broker acknowledgement ledger |
| `pageview-raw-stream` | Original bytes, UTC arrival hours and guarded updates |
| `pageview-postcode-agg-stream` | Arrival cutoff, event-time windows and sorted output |
| `pageview-monitoring` | Shared DuckDB queries, HTTP dashboard, watcher and Lambda handlers |
| `infra` | LocalStack configuration at the root, separate `foundation` and `demo` roots for Ireland |

## Select the stream at deployment

Compose supplies environment variables. Terraform supplies equivalent [Managed Flink runtime properties](https://docs.aws.amazon.com/managed-flink/latest/java/how-properties.html). Normalize both into one validated job configuration. Select a source for each consumer and a sink for the generator at startup using `stream_backend`. Fail before submitting any job on missing, conflicting or unsupported settings.

| Configuration | Local profile | AWS profile |
| --- | --- | --- |
| `stream_backend` | `kafka` | `kinesis` |
| Destination | `kafka:9092`, topic `pageviews`, one partition, `LogAppendTime` | Run-specific stream ARN in `eu-west-1`, `PROVISIONED`, one shard, 24-hour retention |
| First read | Groups `raw-v1` and `agg-v1`, committed offset or earliest | Two independent polling readers from `TRIM_HORIZON` on a new stream |
| Resume | Checkpointed partition offsets | Checkpointed shard positions |
| Identity | `user_id` key, `event_id` header, `record_type` for progress | Proposed partition keys `v1:visit:<uuid>` and `v1:progress`, with no KPL aggregation |
| Object store | LocalStack endpoint, path style and dummy credentials | Private regional S3 through execution roles, no endpoint override |

Keep the original value bytes untouched. A common envelope carries kind, stable ID, payload, arrival time and source position. Validate the transport metadata before applying business rules. Decode progress before counting or archiving. Use one partition or one shard for the ordered writer assumption. Persist full [Kinesis sequence numbers](https://docs.aws.amazon.com/kinesis/latest/APIReference/API_Record.html) as decimal strings and compare numerically **within the same shard**. Never cast to a Java `long` or compare decimal text lexically. Reject cross-stream comparisons. Repartitioning, resharding and changing backends require a separate migration. Start with clean state and a fresh output prefix when switching transports.

The current local build pins Flink 2.3.1 and Kafka connector `5.1.0-2.3`. Test the Java 17 cloud assembly against the [AWS 2.3.0 runtime](https://docs.aws.amazon.com/managed-flink/latest/java/flink-2-3.html) and [AWS-listed Kinesis source and sink](https://docs.aws.amazon.com/managed-flink/latest/java/how-flink-connectors.html) `6.0.1-2.0`. Share job logic and build tested connector-specific distributions if dependencies conflict. Verify Java compatibility, service loaders, serializer snapshots and AWS SDK isolation before rollout.

### One shard, two readers

[Shared polling](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/datastream/kinesis/) avoids enhanced fan-out charges. Both consumers share [five GetRecords calls per second per shard](https://docs.aws.amazon.com/streams/latest/dev/service-sizes-and-limits.html). Each synchronous polling client loads `KinesisReadPacing` through the SDK interceptor resource. It spaces attempts by at least 500 ms, including busy reads and retries. Keep connector retry backoff and jitter. Test steady traffic, empty polls and catch-up. Tuning only the empty-read delay cannot bound busy reads. Measure throttles and iterator age. Do not add a third reader for monitoring.

### Time and ordering

Kafka append time is the current arrival clock. Kinesis [ApproximateArrivalTimestamp](https://docs.aws.amazon.com/kinesis/latest/APIReference/API_GetRecords.html) has no guarantee of accuracy or monotonicity. Use the arrival metadata of each record for admission even when replay occurs much later. Never substitute consumer wall time.

Keep a checkpointed, nondecreasing watermark. Test small backwards jumps and a jump across a UTC hour. A record arriving behind a closed minute cannot reopen it. Report this separately from missing the deadline. For raw, load the affected hour when needed and apply the same guarded append against its stored shard position. Verify the current hour stays intact. Document any bounded reordering allowance separately from the business grace period. Do not promise identical decisions from independently stamped events near a boundary.

## Generator and admission

At one slot the generator queues source indexes and timestamps two checkpoint intervals ahead. It releases only entries covered by a completed checkpoint. Timers drain committed entries and keep progress flowing during quiet intervals. A restart reuses saved times. New indexes use the current clock after recovery. The queue stops the job at 20,000 pending plans if checkpoints stall. The two consumers still deduplicate independently within their configured horizon. A fresh start without state has a new run salt.

In AWS the first minute tests the configured cutoff with four distinct visits, one byte-identical duplicate and a fifth distinct visit delivered after cutoff. The generator selects a UTC minute whose deadline is near, accounting for grace. Shared dashboards separate this probe from live totals using the reported probe minute. The regular traffic controls take effect after the probe.


- Use [`DataGeneratorSource`](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/datastream/datagen/) in streaming mode with `RateLimiterStrategy.perSecond(tps)`, a very large bounded count such as `Long.MAX_VALUE` and parallelism one. The controller ends the demo. The source must not stop after a fixture or a fixed number of live minutes.
- For each original visit, choose the late and duplicate flags independently. Use reproducible IDs and payload bytes across retries. Store pending visits, chosen times and flags in checkpointed state. Use processing-time timers to release delayed visits without blocking the source. Duplicate at release with the exact ID, payload and timestamp. Network retries still require consumer deduplication. Keep a progress signal during quiet intervals.
- Sample a broad, seeded catalogue of [UK postcode districts](https://www.ons.gov.uk/methodology/geography/ukgeographies/postalgeography). A [faker library](https://www.datafaker.net/documentation/getting-started/) can generate candidate postcodes. Normalize case and spaces, extract the outward part and validate its shape and catalogue membership. A regex alone cannot prove allocation. Preserve `EC2` and `SW19` for the fixture and keep arbitrary postcodes out of metric labels.
- Supply the [workflow parameters](AWS-Deployment.md#inputs) to the generator and `grace_seconds` to aggregation. Both consumers maintain independent one-hour event-ID deduplication. A new ID with the same payload is a distinct visit. Reject when `arrival_ms >= minute_end_ms + grace_seconds × 1000`. Test the exact millisecond either side. Preserve late visits in raw.

## Output layout

```text
raw/year=2026/day=12-12/hour-10.ndjson              one object per UTC broker-arrival hour, refreshed every 15 s
agg/year=2026/day=12-12/hour=10/minute-04.ndjson    one object per populated UTC event minute, written once
fixtures/latest.json                                ledger of the last fixture run (used by verify)
```

An aggregate object contains one row per postcode, sorted by postcode.

```json
{"postcode":"EC2","window_start":"2026-12-12T10:04:00Z","pageviews":1}
{"postcode":"SW19","window_start":"2026-12-12T10:04:00Z","pageviews":3}
```

## Current Kafka processing and recovery

**Two clocks.** The payload timestamp selects the UTC minute. Kafka's `LogAppendTime` decides whether the
visit arrived before the deadline, even when Flink reads a backlog after a restart. The generator sends
a progress record (`record_type=progress`, empty value) every second while quiet. It advances the source
watermark and is excluded from every count and file. If the producer stops completely, the last minute waits
for stream time to advance.

**Validation.** Malformed JSON, missing or mistyped fields, and payload times more than
`FUTURE_SKEW_SECONDS` (60) ahead of the broker are rejected from counting with a reason-coded metric.
The generator sends one single-line JSON value per visit. Raw retains even invalid single-line values
unchanged. It skips values containing a literal line break and increments `raw_multiline_rejected`.

**S3 writes.** Small whole-object PUTs through the AWS SDK. Flink's `FileSink` would produce part files tied to
checkpoints instead of deterministic keys. A PUT can complete before the next checkpoint, so every write is
idempotent.

- *minute objects* are created with `If-None-Match: *`. An identical replay is accepted. Different content
  leaves the original in place and raises `minute_publish_conflicts`.
- *raw hour objects* carry the highest included Kafka offset and a SHA-256 in object metadata. A snapshot with
  a lower offset never replaces a newer one, an equal offset must have equal content, and replacements are
  guarded by `If-Match: <etag>`. When the writer opens an hour whose object already exists, for example after
  a restart without its checkpoint, it seeds its buffer from that object and skips offsets already archived. The
  next snapshot therefore extends the hour and never truncates it.
- A fresh aggregation job without saved state starts at its committed offsets. Counts for a minute split by
  that restart can be incomplete. Restore a checkpoint or savepoint for continuity. If a recount of an
  existing minute differs, the original stays in place and the conflict alert fires.

Both conditional operations were verified against the pinned LocalStack image.

**State and recovery.** Exactly-once checkpoints every 10 s, stable operator uids, and retained checkpoints
on cancel or crash. Source offsets, dedup state, open minutes, timers and the current raw hour buffer restore
together.

### How the minute window closes

Both jobs run at parallelism one on a single Kafka partition. At fewer than 100,000 visits per day,
the average rate is under 1.16 visits per second.

1. **Check each visit.** A watermark describes earlier input. For example, a 06:01:57 visit appended at
   06:02:05.156 can reach an open window before the watermark catches up. `MinuteAdmission` checks
   `brokerTime < minuteEnd + grace` on each record, including the first one after the cutoff and any
   others in the same burst. Rejections increment `late_visits` and remain in raw.
2. **Move to visit time.** The source watermark is the largest broker timestamp seen minus 1 ms.
   `MinuteAdmission` sets the record timestamp to the visit time and subtracts grace once from each
   upstream watermark. When broker time reaches 06:02:05.000, the next watermark reaches 06:01:59.999,
   the last millisecond of the 06:01 window. Heartbeats alone can trigger this. Checkpointing the
   last forwarded watermark prevents reopening a closed minute after clock regression. Checkpointing
   pending minute boundaries keeps `open_minutes` and `pending_minute_overdue_ms` accurate on restore.
3. **Count and publish.** Key by UTC minute start so all postcodes for one file share a single
   tumbling event-time window. `CountPostcodes` increments one counter per postcode as visits arrive.
   When the watermark closes the minute, Flink passes the map to `ToMinute` for sorting and emits
   one result. Empty minutes produce no file. Flink cleans up the window with zero allowed lateness.

See the [implementation plan](Pageviews-Implementation-Plan.md) for the tests required before enabling the managed path.
