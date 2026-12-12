# Real-time pageview counts by postcode

**Checkout.com take-home · Architecture decision and implementation plan**

Choose the **Kafka track**. Run a Java 17 sample producer, one Kafka broker and one Apache Flink job with Docker Compose. The job writes the original pageviews to `raw/` and one count per postcode per UTC minute to `aggregates/`. Use DuckDB to verify the files. The streaming application needs no external database.

At the stated ceiling of 100,000 visits per day, average traffic is about 1.16 events per second. Start with one Kafka partition and Flink parallelism of one. The design choices worth demonstrating are how a late visit is counted, when a file becomes readable, and what survives a restart.

## Architecture

```mermaid
flowchart TD
    P["Java sample producer"] --> K["Kafka topic: pageviews"]
    K --> S["Flink source: original Kafka value"]
    S --> R["Raw file sink: raw/"]
    S --> V["Parse JSON and validate timestamp"]
    V -->|Valid| W["Event-time watermark and one-minute count by postcode"]
    V -->|Invalid| E["Invalid-record metric"]
    W -->|Window closes| A["Aggregate file sink: aggregates/"]
    W -->|Window already closed| L["Late-event side output and metric"]
    R -.-> D["DuckDB verification"]
    A -.-> D
```

Both sinks use a local volume in the demo and S3 prefixes on AWS. Flink checkpoints record source progress, window state and sink recovery information. DuckDB runs separately, once files have been committed.

## Input and output contracts

| Data | Contract |
|---|---|
| Input | One compact, single-line UTF-8 JSON object per Kafka value. Fields are integer `user_id`, string `postcode`, string `webpage` and integer `timestamp` in epoch **seconds**. Produce valid JSON with double quotes. |
| Raw archive | Branch before parsing. Copy the original Kafka value bytes, adding a newline only as the record delimiter. Preserve field order, spelling, whitespace and malformed single-line payloads. Treat the archive as opaque bytes when inspecting malformed records. |
| Live aggregates | One append-only JSON row per **nonempty** postcode/window. Use UTC window start and a 64-bit count. For example, `{"postcode":"SW19","window_start":"2026-12-11T10:04:00Z","pageviews":2}`. Put multiple postcodes and minutes in a part file. |
| User identity | The users-stream reference explains the meaning of `user_id`. Count every visit using the postcode **on that pageview**. If one person visits from SW19 and later EC2, both postcodes receive a view. A users join or CDC feed would become relevant for enrichment such as customer tier at visit time. |

## Event time, late arrivals and publication

1. **Assign event time from the payload.** On the aggregate branch, validate the fields and convert epoch seconds to milliseconds. Apply a configurable upper bound on future clock skew before a record can advance the watermark. A valid historical timestamp can still be used for replay. Increment a reason-specific counter for an invalid record. Its raw payload has already branched to the archive.
2. **Count arrivals incrementally.** Key by postcode and use a one-minute UTC tumbling window with an incremental `AggregateFunction`. The interval starting at 10:04 includes 10:04:00 through 10:04:59. A visit at exactly 10:05:00 starts the next minute.
3. **Allow 10 seconds of out-of-order event time.** Use `WatermarkStrategy.forBoundedOutOfOrderness(Duration.ofSeconds(10))`. This is a configurable demo assumption. For example, a 10:04:58 visit can still enter its window after a 10:05:04 visit. The trigger depends on the actual watermark that has reached the window operator. In production, tune the delay against the measured late-event rate and required freshness.
4. **Publish one live total.** Keep Flink's `allowedLateness` at zero and collect `sideOutputLateData`. When a window has closed, increment the late-event counter and keep the original visit available in `raw/`. Positive allowed lateness can cause Flink to emit revised totals. Appending both 7 and 8 for the same key would let a downstream sum incorrectly report 15.
5. **Commit readable files.** Enable exactly-once checkpoints and explicitly roll both row-format file sinks on checkpoint. Start with a 10-second checkpoint interval locally. With timestamps tracking wall time, steady traffic and healthy checkpoints, a minute's file should typically appear around **10–20 seconds after minute-end**, plus processing and checkpoint completion time. Short intervals also produce smaller files. Give output and checkpoint data separate persistent locations.

**Quiet periods.** Mark idle inputs when running with multiple partitions so one quiet partition cannot hold back active ones. If the whole source goes quiet, an event-driven watermark can stall. Drive the demo with a later timestamp or end a bounded test source to close the last window under test. A strict wall-clock publication deadline would call for provisional counts and an explicit correction contract.

**Historical completeness.** The live row represents events admitted before closure. If historical reports must include every valid arrival, use DuckDB to recount affected postcode/minute keys from the committed raw archive and publish a versioned replacement dataset. Readers must select the published version for the key. Keep this optional reconciliation separate from the live submission.

**Recovery guarantee.** Restore the job from its completed checkpoint with access to the same Kafka log and output storage. Replayed source offsets should not create duplicate committed records. Two distinct Kafka records with identical payloads still count as two visits. The input provides no event ID for application-level deduplication.

## Technology choices and AWS compatibility

| Choice | Decision and trade-off |
|---|---|
| Java 17, Maven, Jackson, Flink DataStream | Use one language for producer, job and tests. DataStream exposes the raw-byte branch, late side output and checkpoint-aware file sink. Pin the Flink runtime, Docker image and a compatible Kafka connector. Flink 2.3.0 with Java 17 is an AWS-supported combination. |
| Kafka Streams | A good alternative when results go to another Kafka topic. For this assignment, Flink writes both required file outputs and handles their recovery within the job. |
| DuckDB | Run independent SQL checks over committed files, or perform a bounded historical recount. Using it as the live processor would leave Kafka progress, event-time window closure and reliable file publication to application code. |
| Apache Iceberg | Consider it for a shared historical aggregate table if consumers need snapshot reads or published corrections. That adds catalog and file-maintenance work to a task whose immediate output is two folders. |
| Apache Fluss | Consider it if multiple applications need continuously maintained tables, keyed lookups or a streaming changelog. The exercise already specifies the input log and has no online lookup consumer. |

| Component | Local Docker Compose | AWS equivalent |
|---|---|---|
| Source | Single Kafka broker in KRaft mode. Run the producer inside Compose. | Amazon MSK preserves the Kafka API. If choosing the Kinesis track instead, adapt the producer to Kinesis Data Streams and replace the Flink source connector. |
| Compute | One JobManager and one TaskManager. Keep bootstrap servers, paths and timing knobs in configuration. | Amazon Managed Service for Apache Flink on a matching runtime. Configure connector dependencies, network access and authentication for the target source. |
| Storage | Bind-mount output for inspection and persist checkpoints across TaskManager restarts. Give Flink processes consistent access to those paths. | Use private S3 prefixes for raw and aggregate files. On Flink 2.3, use the supported Hadoop S3 filesystem plugin for the file sink. Configure managed recovery and snapshots separately from business output. |
| Provisioning | Compose and a repeatable job submission command. The local demonstration requires only Docker Compose. | If delivering the AWS track, include Terraform for the stream, storage, roles and managed application. For the Kafka submission, document this mapping and state which environment was actually tested. |

## Implementation plan

| Order | Work | Acceptance check |
|---|---|---|
| 1. Bootstrap the repo | Create a Maven project, pin dependencies and images, and define the broker and Flink services in Compose. Add health checks and initialise the topic. | A fresh checkout starts on a laptop using documented commands and no cloud credentials. |
| 2. Build the producer | Provide a seeded fixture mode and a continuous live mode. Cover multiple postcodes, repeat visitors, minute boundaries and out-of-order timestamps. | The fixture produces the same Kafka values in a known order on every clean run. |
| 3. Implement both branches | Consume Kafka value bytes, archive them, parse and validate the aggregate branch, assign watermarks and write window counts. Add durable checkpoints and checkpoint-based rolling. | The raw branch preserves the fixture bytes. The aggregate branch emits the expected key, window start and count. |
| 4. Verify correctness and recovery | Use JUnit 5 for parsing and boundary tests. Integrate a Kafka Testcontainer, a Flink mini-cluster and a real temporary output directory. Add an independent DuckDB recount for the valid, admitted fixture. | Tests distinguish out-of-order from post-closure events, preserve invalid input, and detect duplicate or missing committed rows after restoring from a checkpoint. |
| 5. Package the demonstration | Publish the source in a public GitHub repository. Document prerequisites, one-command demo, expected rows, where files appear, cleanup and how to rerun from clean state. Include this diagram, key assumptions and the AWS mapping. | A reviewer can clone, run, inspect and stop the pipeline using the README. A clean run uses fresh topic, output and checkpoint state. |

### Deterministic acceptance example

Use one partition. All records below have postcode `SW19` and share a UTC date. Drive the watermark explicitly in the window test. In the end-to-end test, wait for the first aggregate to commit before publishing record 4.

| Arrival order | Payload time | Expected behaviour |
|---|---|---|
| 1 | 10:04:40 | First visit in the 10:04 window. |
| 2 | 10:05:04 | First visit in the 10:05 window. The 10:04 window is still open. |
| 3 | 10:04:58 | Out of order and admitted. The 10:04 count becomes 2. |
| Progress event | 10:05:12 | A real visit in the 10:05 window. As the watermark advances past 10:05:00, the job emits `SW19 / 10:04 / 2`. |
| 4 | 10:04:57 | Arrives after closure. The late counter increases by 1. The published 10:04 count stays 2. |

The raw archive contains **five records**. An unrestricted historical recount finds **three** visits in the 10:04 minute, explaining the difference from the live total of **two**. For the restart test, process further records after a successful checkpoint, fail a TaskManager before the next checkpoint succeeds, and restore. Compare the complete committed output to an uninterrupted run.

## Extra bonus — implementation priorities

| Bonus | Recommended implementation | How to demonstrate it |
|---|---|---|
| Monitoring and alerting | Track received records, invalid timestamps, late arrivals, Kafka consumer lag, watermark progress and time since the last successful checkpoint. Alert on sustained checkpoint failures and on watermark stalls **while valid events continue arriving**. | Use the Flink UI locally and document the equivalent CloudWatch alarms for AWS. Inject a late record and check the counter. A quiet website alone should not raise an alert. |
| Security | Use synthetic fixtures and keep raw payloads, user IDs and full URLs out of logs. Log Kafka partition, offset and a reason code. Keep Kafka on the Compose network and bind the Flink UI to `127.0.0.1`. For AWS, use TLS, IAM-authenticated MSK, separate producer and Flink roles, S3 Block Public Access and an analyst role scoped to aggregate output. | Send valid, far-future and valid pageviews in that order. Verify that every payload is archived, only genuine visits count, and logs contain no full event. In AWS, an aggregate reader should be able to read counts and receive an access denial for raw records. |
| Automation | Run the fixture and integration tests in GitHub Actions with read-only repository permissions. Pin third-party actions by commit SHA. Make the local demo and CI use the same fixtures and assertions. | Show a passing commit and the command that reproduces the checks locally. Give the checkpoint/restart test priority over adding services to the demo. |
| Diagrams | Embed the Mermaid diagram above in the public README. Label the branch before parsing, the event-time window, both sinks and the independent verifier. | GitHub renders the diagram directly. Use the late-arrival fixture to walk through the diagram in the interview. |

## Primary references

- [Flink 2.3 event-time watermarks](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/event-time/generating_watermarks/) · [Window lifecycle and late side outputs](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/operators/windows/) · [FileSink rolling and commit semantics](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/datastream/filesystem/)
- [Managed Flink 2.3 runtime and Java support](https://docs.aws.amazon.com/managed-flink/latest/java/flink-2-3.html) · [Flink S3 filesystem support](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/filesystems/s3/) · [Amazon MSK IAM authentication](https://docs.aws.amazon.com/msk/latest/developerguide/iam-access-control.html)
- [DuckDB JSON reader](https://duckdb.org/docs/stable/data/json/loading_json) · [Iceberg maintenance](https://iceberg.apache.org/docs/latest/maintenance/) · [Fluss table types](https://fluss.apache.org/docs/table-design/overview/)
- [Docker port publishing](https://docs.docker.com/engine/network/port-publishing/) · [S3 security practices](https://docs.aws.amazon.com/AmazonS3/latest/userguide/security-best-practices.html) · [GitHub Actions security](https://docs.github.com/en/actions/reference/security/secure-use) · [Testcontainers for Kafka](https://java.testcontainers.org/modules/kafka/)
