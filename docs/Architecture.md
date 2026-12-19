# How a visit becomes a file

```mermaid
flowchart LR
    G["Flink generator ×3"] --> S["Kafka partitions ×3 or Kinesis shards ×3"]
    S --> R["Raw reader ×3"]
    S --> A["Aggregation reader ×3"]
    R -->|"Parquet by hour and source partition"| B["S3 or LocalStack"]
    A -->|"NDJSON by minute"| B
    B --> D["DuckDB recount"]
    D --> V["Dashboard snapshot"]
    H["Job health and metrics"] --> V
    H --> E["Grafana or CloudWatch alarms"]
```

Each job owns its checkpoints and can restart independently. Compose provides nine Flink slots, RocksDB state and incremental checkpoints. AWS runs three Managed Flink applications. Both deployments start the readers before the generator.

## Transport and identity

[StreamConfig](../pageview-common/src/main/java/io/pageview/common/stream/StreamConfig.java) selects the broker. Compose supplies environment variables. Managed Flink supplies the `pageview` [property group](https://docs.aws.amazon.com/managed-flink/latest/java/how-properties.html). Environment values take precedence.

| | Local | AWS |
| --- | --- | --- |
| `STREAM_BACKEND` | `kafka` | `kinesis` |
| Stream | `pageviews`, three partitions | `pv-eu1-pageviews`, three provisioned shards |
| First start | `raw-v2` and `agg-v2` use committed offsets or earliest available | Two polling readers start at `TRIM_HORIZON` |
| Broker time | `LogAppendTime` | `ApproximateArrivalTimestamp` |
| Resume | Checkpointed offsets | Checkpointed shard positions |

[GeneratorJob](../pageview-generator-stream/src/main/java/io/pageview/generator/stream/GeneratorJob.java) uses Flink’s rate-limited `DataGeneratorSource`. The configured rate is shared across subtasks. Each visit gets a new lowercase UUID, sent as the Kafka key or Kinesis partition key. The [four JSON fields](../README.md) stay unchanged. There are no heartbeat records.

The seed and source index choose a weighted postcode, page, user and delay/duplicate flags. A seed repeats the mix. Replaying a generated index creates a fresh ID and timestamp. [DelayVisits](../pageview-generator-stream/src/main/java/io/pageview/generator/stream/DelayVisits.java) uses keyed Flink state and a processing-time timer for simulated delays. A duplicate repeats the original ID and bytes.

## Keys and time

| Stage | Flink key | Why |
| --- | --- | --- |
| Both readers | `event_id` | Send all copies of the ID to one keyed state entry, independently of broker partitioning. |
| Raw after deduplication | Source label such as `kafka-0` or a Kinesis shard ID | Keep each partition’s active hour together. Several labels can map to the same writer. |
| Aggregation after deduplication | `(full postcode, floorMod(eventId.hashCode(), 64))` | Spread a popular postcode across buckets. The same ID always selects the same bucket. |
| Final merge | One `windowAll` per UTC minute | Sum one subtotal per occupied bucket, then write one sorted result. |

[DeduplicateFunction](../pageview-common/src/main/java/io/pageview/common/flink/DeduplicateFunction.java) stores a Boolean with [Flink state TTL](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/fault-tolerance/state/#state-time-to-live-ttl). The first acceptance starts a ten-minute processing-time horizon. A repeat at 599 seconds is dropped without refreshing the flag. At 600 seconds it can count again. Two IDs with identical values count twice. Each reader has its own clock and state, so replay around expiry can give different outcomes.

**Raw uses no watermarks.** It keeps the original bytes and routes valid visits by their payload timestamp. A missing or invalid ID bypasses deduplication. Invalid IDs or malformed payloads go to `raw/invalid/` by broker hour.

**Aggregation applies grace once.** [DeliveryFilter](../pageview-common/src/main/java/io/pageview/common/flink/DeliveryFilter.java) rejects invalid deliveries and timestamps over 60 seconds ahead of broker time inside the deserializer. This keeps rejected traffic from advancing a watermark or keeping a quiet split active. A negative future-skew setting fails at startup.

[PostcodeAggregationJob](../pageview-postcode-agg-stream/src/main/java/io/pageview/agg/PostcodeAggregationJob.java) assigns payload event time at the source and uses `forBoundedOutOfOrderness` with a default five-second grace. The slowest active split controls progress. Splits with no accepted records for 30 seconds become idle. Zero disables idleness. When every split goes quiet the last window can stay open.

For example, a 10:04:58 visit belongs to the minute starting 10:04 UTC. Once all active splits reach 10:05:05, the next watermark can close that minute. A later delivery for 10:04 goes to the late side output and increments `late_visits`. The archive still accepts it.

Each one-minute window uses `reduce` on [PostcodeCount](../pageview-postcode-agg-stream/src/main/java/io/pageview/agg/PostcodeCount.java). Flink timestamps a subtotal at the last millisecond of its window, so the next one-minute window receives it in the same minute. With 269 generated postcodes, the final task handles at most 17,216 subtotals per minute before any verification traffic. The task stores these until the window fires, so a much larger postcode catalogue would increase its memory requirement.

## Output layout

```text
raw/date=2026-12-19/hour=10/partition=kafka-0/part-<id>-<n>.parquet
raw/invalid/date=2026-12-19/hour=10/partition=kafka-2/part-<id>-<n>.parquet
agg/date=2026-12-19/hour=10/minute=04/part-<id>-<n>.ndjson
```

Both readers use the [Flink FileSink](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/datastream/filesystem/#file-sink) over `s3a://`. The raw [Parquet writer](../pageview-raw-stream/src/main/java/io/pageview/raw/RawParquet.java) uses Zstd and writes `original` (required binary), `postcode` (string) and `timestamp` (64-bit epoch seconds). Malformed payloads have null extracted fields. With a bad key and a valid payload, the row keeps its fields under `raw/invalid/`. The recount reads just the two typed columns in DuckDB after downloading a new part.

Raw rolls at every checkpoint, normally every 60 seconds. Each active hour/partition bucket can get another part. A 10:59 visit delivered at 11:02 goes to the 10:00 prefix. Existing objects stay untouched. This removes the full-hour flush and rewrite at rollover.

Aggregation and generation checkpoint every ten seconds. Each populated, closed minute produces one small NDJSON part, ordered by full postcode. For example

```json
{"postcode":"EH4 3YE","window_start":"2026-12-19T10:04:00Z","pageviews":3}
```

## Processing and recovery

The producer delivers at least once. Flink commits finished parts on successful checkpoints. [OutputLayout](../pageview-common/src/main/java/io/pageview/common/OutputLayout.java) excludes temporary objects. Each job commits separately, so a live result can precede its raw part.

Restore the job’s checkpoint or savepoint to keep positions and keyed state together. A replay can arrive before the first restored watermark. [PublishMinute](../pageview-postcode-agg-stream/src/main/java/io/pageview/agg/PublishMinute.java) remembers the last published window start and suppresses a repeated or older result. The [monitor](Monitoring.md#recount-finished-parts) flags multiple parts for one minute as a conflict.

Three shards give a nominal 3,000 records/s across the stream. [Per-shard limits](https://docs.aws.amazon.com/streams/latest/dev/service-sizes-and-limits.html) also constrain bytes and polling calls. Both readers share the read allowance. [KinesisReadPacing](../pageview-common/src/main/java/io/pageview/common/flink/KinesisReadPacing.java) limits busy reads and retries per client because the connector’s empty-read interval only covers empty replies. Check throttling and iterator age on AWS before drawing conclusions from [local throughput](Deployment-Local.md#change-the-traffic).
