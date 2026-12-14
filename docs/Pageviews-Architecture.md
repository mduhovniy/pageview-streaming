# Pageview architecture

## Topology

Each environment runs the same three logical jobs at parallelism one with normal slot sharing. The generator writes to the selected stream. Two independent consumers each see every delivery. A stopped aggregation job leaves the archive running.

```mermaid
flowchart LR
    G["Flink generator"] --> S["Kafka locally or Kinesis in EU-1"]
    S --> R["Flink raw archive"]
    S --> A["Flink postcode counts"]
    R -->|raw/| B["Private S3 or LocalStack"]
    A -->|agg/| B
    B --> D["DuckDB recount"]
    D --> N["Read-only dashboard snapshot"]
    H["Job and delivery metrics"] --> N
    H --> E["Grafana alerts or CloudWatch and SNS"]
```

Locally the jobs share a three-slot Flink cluster. On [AWS EU-1](AWS-Deployment.md), the manual workflow builds from `main` and applies a single Terraform stack. The two single-slot Managed Flink readers consume one Kinesis shard. Terraform creates the generator last, after the readers and monitoring resources. A running generator continues until stopped or destroyed.

Each release has three Flink JARs and one ARM64 Lambda JAR shared by the DuckDB monitor and the read-only HTTP handler. [Redeployment](AWS-Deployment.md#update-or-destroy) rotates the keys without replacing the data bucket. A separate versioned S3 bucket holds Terraform state across runs and destroys.

| Module | Responsibility |
| --- | --- |
| `pageview-common` | Event contract, transport envelopes, source positions, deduplication and conditional storage writes |
| `pageview-generator-stream` | Startup probe and continuous rate-limited Flink traffic to Kafka or Kinesis |
| `pageview-raw-stream` | Original bytes, UTC arrival hours and guarded updates |
| `pageview-postcode-agg-stream` | Arrival cutoff, event-time windows and sorted output |
| `pageview-monitoring` | Shared DuckDB queries, HTTP dashboard, watcher and Lambda handlers |
| `infra` | LocalStack at the root and one EU-1 stack under `infra/aws` |

## Select the stream at deployment

`STREAM_BACKEND` selects the source for both readers and the sink for the generator. Compose supplies environment variables. Terraform sets the equivalent [Managed Flink properties](https://docs.aws.amazon.com/managed-flink/latest/java/how-properties.html).

| Setting | Local | AWS EU-1 |
| --- | --- | --- |
| Stream | Kafka topic `pageviews` with one partition | Provisioned Kinesis stream `pv-eu1-pageviews` with one shard and 24-hour retention |
| Start | Groups `raw-v1` and `agg-v1` from committed offsets or the earliest record | Independent polling readers from `TRIM_HORIZON` |
| Arrival time | Kafka `LogAppendTime` | Kinesis `ApproximateArrivalTimestamp` |
| Resume | Checkpointed offsets | Checkpointed shard positions |
| Storage | LocalStack S3 with dummy credentials | Private S3 through workload roles |

The original JSON stays byte-for-byte intact. Kafka carries `user_id` in the key and `event_id` in a header. Kinesis carries `v1:visit:<UUID>` in the partition key, outside `Data`. Both consumers deduplicate the same ID for an hour. A retry keeps its ID. Two distinct IDs with identical JSON still count twice. If the stream grew to multiple shards, this key would no longer keep all visits from a user on the same shard.

When traffic is quiet the generator sends progress records every second, marked by `record_type=progress` on Kafka and `v1:progress` on Kinesis. These advance stream time without entering counts or files. If the generator stops, the last minute can remain open until traffic resumes.

## Generation and admission

A [DataGeneratorSource](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/datastream/datagen/) runs continuously at the [configured rate](AWS-Deployment.md#inputs). The generator schedules indexes two checkpoint intervals ahead and releases them after a completed checkpoint. Checkpointed timestamps, a saved salt and a seed keep retry IDs and bytes stable.

A fresh generator tests one UTC minute with four distinct on-time visits, one exact duplicate and one late visit. It stores the probe minute separately from the cutoff so a change of grace on restore preserves the original minute. The dashboard excludes this minute from traffic and rankings.

Both the startup check and regular visits draw from 269 synthetic [UK-format postcodes](https://www.mrs.org.uk/pdf/postcodeformat.pdf). Each curated district has a deterministic inward code of one digit and two letters. A skewed draw preserves the district popularity and repeatable output. The result has the expected shape, with no claim that it identifies a deliverable address.

The archive preserves the full postcode and the aggregation uses it as the grouping key. For example, `EH4 3YE` and `EH4 3YF` count separately if supplied. Only the local Prometheus label uses a bounded set of known postcodes plus `other`.

Late and duplicate flags are independent. Processing-time timers release delayed visits without blocking the source. A duplicate travels with its original. Arrival at or after `minute_end + grace` excludes a visit from the live count but keeps it in the archive.

## Output layout

```text
raw/year=2026/day=12-12/hour-10.ndjson              one object per UTC broker-arrival hour, refreshed every 15 s
agg/year=2026/day=12-12/hour=10/minute-04.ndjson    one object per populated UTC event minute, written once
```

An aggregate object contains one row per postcode, sorted by postcode.

```json
{"postcode":"EH4 3YE","window_start":"2026-12-12T10:04:00Z","pageviews":1}
{"postcode":"LE5 8FZ","window_start":"2026-12-12T10:04:00Z","pageviews":3}
```

## Processing and recovery

**Two clocks.** The payload timestamp selects the UTC minute. The recorded broker arrival time determines admission, including during replay. [Kinesis arrival times](https://docs.aws.amazon.com/kinesis/latest/APIReference/API_GetRecords.html) can move backwards. A checkpointed watermark keeps closed minutes closed.

**Validation.** Malformed JSON, missing or mistyped fields, and payload times more than
`FUTURE_SKEW_SECONDS` (60) ahead of the broker are rejected from counting with a reason-coded metric.
The generator sends one single-line JSON value per visit. Raw retains even invalid single-line values
unchanged. It skips values containing a literal line break and increments `raw_multiline_rejected`.

**S3 writes.** Small whole-object PUTs through the AWS SDK. Flink's `FileSink` would produce part files tied to
checkpoints instead of deterministic keys. A PUT can complete before the next checkpoint, so every write is
idempotent.

- *minute objects* are created with `If-None-Match: *`. An identical replay is accepted. Different content
  leaves the original in place and raises `minute_publish_conflicts`.
- *raw hour objects* carry the highest included source position and a SHA-256 in object metadata. A snapshot with
  a lower offset never replaces a newer one, an equal offset must have equal content, and replacements are
  guarded by `If-Match: <etag>`. When the writer opens an hour whose object already exists, for example after
  a restart without its checkpoint, it seeds its buffer from that object and skips offsets already archived. The
  next snapshot therefore extends the hour and never truncates it.
- On Kafka a fresh aggregation job without saved state starts at its committed offsets. Counts for a minute split by
  that restart can be incomplete. Restore a checkpoint or savepoint for continuity. If a recount of an
  existing minute differs, the original stays in place and the conflict alert fires.

Both conditional operations were verified against the pinned LocalStack image.

**State and recovery.** Exactly-once checkpoints every 10 s, stable operator uids, and retained checkpoints
on cancel or crash. Source offsets, dedup state, open minutes, timers and the current raw hour buffer restore
together.

### How the minute window closes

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
