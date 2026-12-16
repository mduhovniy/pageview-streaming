# Pageview architecture

## Topology

Three Flink jobs run at parallelism one. The generator writes to a stream. Two independent readers follow it, so you can [pause aggregation](Deployment-Local.md#stop-and-restore-a-consumer) while the archive keeps growing.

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

The local jobs share a three-slot Flink cluster. In [AWS](Deployment-AWS.md), each job runs as a separate Managed Flink application. Both deployments start the readers before the generator.

## Select the stream at deployment

`STREAM_BACKEND` selects Kafka or Kinesis for all three jobs. [StreamConfig](../pageview-common/src/main/java/io/pageview/common/stream/StreamConfig.java) reads Compose environment variables or [Managed Flink properties](https://docs.aws.amazon.com/managed-flink/latest/java/how-properties.html) and rejects mixed settings.

| Setting | Local | AWS EU-1 |
| --- | --- | --- |
| Stream | Kafka topic `pageviews` with one partition | Provisioned Kinesis stream `pv-eu1-pageviews` with one shard and 24-hour retention |
| Start | Groups `raw-v1` and `agg-v1` from committed offsets or the earliest record | Independent polling readers from `TRIM_HORIZON` |
| Arrival time | Kafka `LogAppendTime` | Kinesis `ApproximateArrivalTimestamp` |
| Resume | Checkpointed offsets | Checkpointed shard positions |
| Storage | LocalStack S3 with dummy credentials | Private S3 through workload roles |

The four JSON fields stay unchanged. Metadata travels separately.

| Delivery | Kafka | Kinesis |
| --- | --- | --- |
| Visit | Key `user_id`, header `event_id` | Partition key `v1:visit:<UUID>` |
| Heartbeat | Header `record_type=progress` | Partition key `v1:progress` |

Each reader remembers the first arrival of an event ID for one hour. A retry keeps the ID and cannot extend that hour. Two IDs with identical JSON count twice. If the ID is missing or invalid, [deduplication](../pageview-common/src/main/java/io/pageview/common/flink/DeduplicateFunction.java) falls back to the stream position, which only catches a replay at that position.

## Generation and admission

The [traffic settings](Deployment-Local.md#change-the-traffic) default to one visit per second. The generator delays 0.1% of visits by two minutes and independently duplicates 0.1%. A retry travels with its original.

* [VisitSchedule](../pageview-generator-stream/src/main/java/io/pageview/generator/stream/VisitSchedule.java) plans each source index two checkpoint intervals ahead. Only a completed checkpoint releases it. The queue normally holds about 20 seconds of visits. If checkpoints stop, the job fails once it holds two minutes of visits, with a floor of 20,000 entries. Replaying a scheduled visit with the same seed and saved salt reproduces its timestamp, ID and bytes.
* [VisitShaper](../pageview-generator-stream/src/main/java/io/pageview/generator/stream/VisitShaper.java) uses timers for delayed visits. If no visit went out in the last second, it sends a heartbeat so the readers can advance time. A stopped generator can leave the last minute open.
* The [269 synthetic postcodes](../pageview-common/src/main/resources/io/pageview/common/traffic/postcodes.txt) are ordered by popularity. Squaring a uniform draw favours the first few. The full postcode is the grouping key, so `EH4 3YE` and `EH4 3YF` count separately. Only the local metric groups unfamiliar postcodes under `other`.

A fresh generator reserves one event minute for the [startup check](Deployment-Local.md#verify-the-startup-minute). It sends four timely visits, one retry and one late visit. The dashboard shows this minute separately from regular traffic. A restore keeps the original probe minute even if grace changes.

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

## How the minute window closes

The JSON timestamp chooses the UTC minute. The broker timestamp decides whether the visit counts. A watermark tells Flink when it can publish.

1. **Validate the payload.** Aggregation rejects malformed JSON, missing or mistyped fields, and timestamps more than `FUTURE_SKEW_SECONDS` (60) ahead of the broker. Raw keeps even malformed single-line values. A literal line break would break NDJSON framing, so raw skips that value and increments `raw_multiline_rejected`.
2. **Check the deadline.** With five seconds of grace, the 10:04 minute accepts arrivals strictly before 10:05:05. [MinuteAdmission](../pageview-postcode-agg-stream/src/main/java/io/pageview/agg/MinuteAdmission.java) checks each arrival because a burst of late visits can precede the watermark that closes their window.
3. **Advance time.** The source watermark follows the highest broker timestamp minus one millisecond, including heartbeats. Admission subtracts grace once. When broker time reaches 10:05:05, the next watermark reaches 10:04:59.999. A saved watermark prevents a [backwards Kinesis clock](https://docs.aws.amazon.com/kinesis/latest/APIReference/API_GetRecords.html) from reopening the minute.
4. **Publish.** [CountPostcodes](../pageview-postcode-agg-stream/src/main/java/io/pageview/agg/CountPostcodes.java) keeps one counter per postcode in a tumbling event-time window. At close, the job sorts the counts once and writes one file. Empty minutes produce no file.

## Processing and recovery

Checkpoints every ten seconds save source positions, pending visits, duplicate history, open windows, timers and the active raw hour. A write can finish before the next checkpoint. [Publishers](../pageview-common/src/main/java/io/pageview/common/store/Publishers.java) makes replay safe with conditional S3 writes.

| Output | On replay |
| --- | --- |
| Minute | Create with `If-None-Match: *`. Identical content succeeds. Different content raises `minute_publish_conflicts` and leaves the original intact. |
| Raw hour | Compare the highest source position and SHA-256. Skip older snapshots and reject different content at the same position. Replace only if the ETag still matches. |

[RawHourWriter](../pageview-raw-stream/src/main/java/io/pageview/raw/RawHourWriter.java) starts from the stored bytes if the hour already exists. A backwards arrival into an earlier hour extends that file without disturbing the current hour. This assumes one ordered partition or shard. Multiple partitions would need separate positions and writers.

Restore from a checkpoint or savepoint for continuity. A fresh Kafka reader may resume at a committed offset halfway through a minute and produce a partial count. The [DuckDB recount](Monitoring.md#recount-downloaded-files) helps explain the difference between archived and live visits.
