# Checkout.com | Real-time pageview pipeline

**Implementation plan · LocalStack laptop demo and AWS deployment · 12 December 2026**

Build **three independently deployable Java applications** around a single Kafka topic. The generator creates controlled traffic. Two Flink jobs consume it independently. One archives the original pageviews and the other publishes the minute counts. Use **DuckDB as an optional reader** for the demo and automated checks. Operational monitoring works even when DuckDB is stopped.

[Architecture](#1-two-deployments) · [Application contracts](#3-the-three-applications) · [Timing and recovery](#4-five-second-cutoff-duplicates-and-recovery) · [Local launch](#laptop-launch-contract) · [AWS workflow](#aws-launch-and-cleanup) · [Implementation order](#8-implementation-order-and-acceptance-tests)

The interview brief sets the four-field JSON contract, real-time delivery, one-minute postcode counts, a public GitHub repository and local Docker execution. This plan follows the Kafka track. The following choices incorporate the additional deployment and demo requirements.

| Decision | Recommendation |
|---|---|
| Scale | One topic, one partition, parallelism 1 per job. Under 100,000 visits/day gives about 1.16 visits/second, 69/minute and 4,167/hour on average at the ceiling. Test bursts separately. |
| Real time | A visit belongs to its UTC event minute. Accept arrivals up to the end of that minute plus a configurable five seconds. Publish one final live result for each populated minute. |
| Raw delivery | Use one NDJSON object key per intake hour. Refresh that key every 15 seconds when data changes. The last snapshot becomes the closed hour. This makes raw visits visible during the interview. |
| Deployment | One Terraform configuration with a target switch, one Compose project for local services and the same application builds in both environments. LocalStack runs only on the laptop and provides S3. |
| What to build first | A clean Docker startup, a controlled minute with a duplicate and two delayed visits, visible S3 files and an independent check of the counts. Then add the AWS deployment and teardown workflow. |

## 1. Two deployments

### Laptop demo

```mermaid
flowchart TD
    C["Docker Compose"] --> T["Terraform init container"]
    T --> B["LocalStack S3 bucket"]
    G["Generator container"] --> K["Kafka KRaft · pageviews · 1 partition"]
    K -->|raw-v1| R["Flink job · Raw"]
    K -->|agg-v1| A["Flink job · Postcode"]
    R -->|raw/| B
    A -->|agg/| B
    B --> D["Optional DuckDB checks"]
    G -.-> M["Prometheus"]
    R -.-> M
    A -.-> M
    M --> V["Grafana dashboards and alerts"]
```

Run one Flink session cluster with a JobManager and a TaskManager with **two slots**. Each job uses one slot. Deploy and cancel each job by its own ID. They share laptop resources and a TaskManager failure can restart both. Separate consumer groups, job state and S3 prefixes let either job be intentionally stopped while the other continues.

**Docker-only prerequisite.** Package Maven, the JDK, Terraform, Kafka administration and the verification client inside containers. Start with Docker Compose v2 and about 4 CPUs and 8 GB available to Docker as a laptop sizing estimate. Measure the actual footprint on a clean machine. Bundle the DuckDB extensions, Grafana provisioning and Flink metrics reporter in the images.

**LocalStack release choice.** Current LocalStack releases require an auth token. For an account-free demo, start with the legacy Community image `localstack/localstack:4.14.0`, pin its tested digest and enable only S3. Keep it on the Compose network with dummy credentials and no Docker socket mount. Make a fresh, token-free pull and S3 compatibility test the first implementation gate. If the legacy image becomes unavailable, using a current authenticated image adds a setup prerequisite. Document this explicitly. [LocalStack release policy](https://blog.localstack.cloud/localstack-single-image-next-steps/) · [Release history](https://github.com/localstack/localstack/releases)

### Personal AWS account

```mermaid
flowchart TD
    W["GitHub Actions with OIDC"] --> T["Same Terraform · target aws"]
    T --> I["ECR image and S3 job artefacts"]
    I --> G["ECS Fargate generator task"]
    I --> R["Managed Flink · Raw"]
    I --> A["Managed Flink · Postcode"]
    G --> K["Private MSK Serverless · pageviews"]
    K -->|raw-v1| R
    K -->|agg-v1| A
    R -->|raw/| B["Private S3 data bucket"]
    A -->|agg/| B
    B --> Q["Optional DuckDB reader on laptop"]
    G -.-> M["CloudWatch dashboards and alarms"]
    R -.-> M
    A -.-> M
    M --> N["SNS notification"]
```

Use **London, `eu-west-2`**, as the initial region. Create the MSK Serverless cluster and two Managed Service for Apache Flink applications in a VPC with private subnets across two availability zones. Set each application's parallelism to one and disable automatic scaling for the demo. Use an S3 gateway endpoint for the jobs. Run the generator as a **time-limited Fargate task**. A public subnet with an assigned public IP and no inbound rules gives the task outbound access for image pulls and logs without a dedicated NAT gateway. Its Kafka traffic uses the private VPC path. Verify the required endpoints, IAM and network routes in the AWS smoke test. [MSK Serverless regions and IAM](https://docs.aws.amazon.com/msk/latest/developerguide/serverless.html) · [Flink VPC access](https://docs.aws.amazon.com/managed-flink/latest/java/vpc.html) · [Fargate networking](https://docs.aws.amazon.com/AmazonECS/latest/developerguide/networking-outbound.html)

## 2. Technology stack and repository

| Area | Shared implementation | Laptop | AWS |
|---|---|---|---|
| Build | Java 17, Maven multi-module, Jackson, JUnit 5 | Multi-stage Docker builds | Same immutable builds tagged by Git SHA |
| Producer | Kafka Java client, idempotence enabled, `acks=all`, Micrometer | Standalone generator container | Same image in ECR, ECS RunTask |
| Transport | Topic `pageviews`, one partition, `message.timestamp.type=LogAppendTime` | Single Kafka KRaft broker, replication factor 1 | MSK Serverless with TLS and IAM authentication, service-managed replication |
| Processing | Flink 2.3.0 DataStream, Kafka connector `4.0.0-2.0`, two executable JARs, AWS SDK for Java v2 | Session cluster, durable checkpoint volume | Two managed applications with separate execution roles and snapshots |
| Output | UTF-8 NDJSON, deterministic keys, small whole-object S3 PUTs | Path-style S3 at `http://localstack:4566` | Regional S3 endpoint, default role credentials |
| Observability | Common metric names and threshold definitions | Prometheus, provisioned Grafana | CloudWatch dashboards, alarms and SNS |
| Verification | DuckDB SQL over bounded reads, Java integration tests | Optional Compose verifier, Kafka Testcontainers and Flink mini-cluster | Same checks against an isolated test run with temporary AWS credentials |

Use `generator/`, `raw-job/`, `agg-job/` and a small `common/` library for the record envelope, deduplication and S3 write rules. Put the deployment code in `infra/` and `compose.yaml`, dashboard definitions in `monitoring/`, SQL and test fixtures in `verify/`, and workflows in `.github/workflows/`. Keep the README and diagrams alongside the public source.

Pin the provider, image digests and connectors after both smoke tests. AWS lists the Java runtime and Kafka connector versions above. Its managed runtime uses CloudWatch for custom metrics. [Managed Flink 2.3](https://docs.aws.amazon.com/managed-flink/latest/java/flink-2-3.html) · [Connector matrix](https://docs.aws.amazon.com/managed-flink/latest/java/how-flink-connectors.html) · [MSK editable topic settings](https://docs.aws.amazon.com/msk/latest/developerguide/serverless-config.html)

## 3. The three applications

### A. Pageview generator

Generate exactly the four fields from the brief as a compact, single-line JSON value. Use `user_id` as the Kafka key and a UTF-8 UUID in the Kafka header `event_id`. A sample value is shown below.

```json
{"user_id":1234,"postcode":"SW19","webpage":"www.website.com/index.html","timestamp":1611662684}
```

- Create the UUID once per logical visit. An intentional duplicate is a second send with the **same ID and identical bytes**. Genuine visits get different IDs even if all four fields match.
- Expose `MODE=live|fixture`, `RATE_PER_SEC=1`, `SEED`, `DURATION_SECONDS`, `LATE_PERCENT=0`, `DELAY_SECONDS` and `DUPLICATE_PERCENT=0`. Schedule delays asynchronously. Log the seed and run configuration. Late injection is a delay request. The aggregation job measures how many actually missed the cutoff.
- Support start, pause, resume and replacement independently of either Flink job. Keep controls in Compose commands or manual workflow inputs. Provide a dedicated read-only **Generator** dashboard for requested rate, acknowledged sends, unique visits, injected duplicates and delays, send failures and acknowledgement latency.
- For the deterministic demo, schedule events relative to the next real UTC boundary. When traffic pauses, send a lightweight progress record once per second with `record_type=progress` and an empty value. Both jobs use its broker timestamp to advance time and exclude it from all business counts and files. On graceful completion, advance past the last pending minute's cutoff before exiting. An abrupt stop can delay final publication until the next record.

### B. Raw Pageview Stream

Consume the original value bytes and Kafka headers in group `raw-v1`. Partition storage by **UTC broker arrival hour**. A delayed pageview goes into the hour in which Kafka accepted it. Copy each retained value byte-for-byte and add a single LF record separator. Keep malformed single-line values in the archive. Never enrich, re-serialise or mask the JSON.

**Identity assumption.** This plan archives one copy per logical visit, following the duplicate-handling preference in the design conversation. Both jobs independently suppress repeated `event_id` values using the same rule below. This preserves the original visit and all unique late arrivals. If a reviewer requires an exact Kafka delivery audit, retain every delivery and store identity metadata separately so a historical recount can identify duplicates. The four-field raw JSON alone cannot reconstruct a Kafka header.

### C. Postcode Aggregation Stream

Consume group `agg-v1`. Parse the value, validate the fields and convert epoch seconds to milliseconds. Accept the postcode recorded on each visit. The users-stream reference describes an identifier relationship. A customer profile join would become useful for an enrichment request such as customer tier at visit time.

- Reject malformed or implausibly future-dated values from counting and increment the relevant metric. Compare the event timestamp with broker intake time using a configurable future-skew guard.
- Use a one-minute UTC interval `[start, end)`. At parallelism one, key by minute start and maintain a small `MapState<postcode, long>` of incremental counts. This lets one timer output all postcodes for the minute in a single file. Sort the rows by postcode for deterministic replay. Omit empty minutes.
- Send each row with precisely the three requested fields. For example, `{"postcode":"SW19","window_start":"2026-12-12T10:04:00Z","pageviews":2}`.

## 4. Five-second cutoff, duplicates and recovery

### README wording

> A pageview belongs to the UTC minute when the visit occurred. The live count accepts it if Kafka appends it before the end of that minute plus five seconds. Set `GRACE_SECONDS` to change the wait. A visit for 10:04:58 arriving at 10:05:04 counts toward 10:04. At 10:05:05 that minute is closed. Later arrivals are counted in a metric and preserved in the raw archive. Publication follows the cutoff and includes any consumer lag, clock progress and S3 write time.

**Why two clocks matter.** A visit at 10:04:01 arriving at 10:04:50 still counts. The grace period is relative to minute-end. Broker append time also keeps the decision stable when a consumer pauses or restores from a checkpoint. A watermark based only on the largest payload timestamp seen would behave differently during quiet periods.

```mermaid
flowchart TD
    S["Kafka record with broker timestamp"] --> P{"Progress record?"}
    P -->|Yes| T["Advance stream time only"]
    P -->|No| U{"ID already seen?"}
    U -->|Yes| D["Duplicate metric"]
    U -->|No| R["Raw job · preserve original bytes"]
    U -->|No| V{"Aggregate job · valid pageview?"}
    V -->|No| X["Invalid metric"]
    V -->|Yes| C{"Append time before cutoff?"}
    C -->|Yes| A["Increment minute and postcode"]
    C -->|No| L["Late metric"]
    A --> F["At cutoff publish one minute file"]
```

The two paths describe independent implementations of a shared rule. Each job reads the topic directly and owns its state.

1. Read the full Kafka record, including timestamp type, append time, partition, offset and headers. Verify `LogAppendTime` in both deployments during topic setup. Generate source watermarks from broker progress on the single partition, including progress records. An event-time timer at `minuteEnd + GRACE_SECONDS` closes the minute. Check the cutoff explicitly on each visit even if the next periodic watermark has yet to fire. Keep admission and time progress in partition order. Detect a broker clock regression and prevent reopening a closed bucket.
2. In each job, use `keyBy(event_id)` with checkpointed seen-ID state and an event-time cleanup timer. Start with a **one-hour** horizon measured from first broker append. Suppress duplicates during that interval. A later resend can appear again in raw and normally misses its original live window. Record this bounded guarantee. For a missing or invalid ID, count a contract violation and use topic/partition/offset as the delivery identity. Never collapse legitimate identical pageviews by hashing the JSON.
3. Trigger one publication per populated minute. Keep the five-second delay in a single setting. Avoid adding another five seconds to the watermark or enabling revised window totals. Discard late data only from the live calculation, with a counter. There is no late-event topic, correction job or additional output tree in the demo.
4. Enable exactly-once Flink checkpoints, initially every 10 seconds, and use stable operator UIDs. Restore each job's own source offsets, deduplication state, active buckets and timers together. Local intentional stops should use a savepoint and resume from it. Use managed snapshots in AWS. A clean historical replay goes to a fresh run prefix or bucket.

[Event-time timers and state](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/operators/process_function/) · [Watermark generation](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/event-time/generating_watermarks/) · [AWS application snapshots](https://docs.aws.amazon.com/managed-flink/latest/java/how-snapshots.html)

## 5. S3 layout and write rules

Use UTC with a four-digit year, month-day and zero-padded hour to keep the paths sortable. With a bucket per environment or isolated run, use these data keys.

```text
raw/year=2026/day=12-12/hour-10.ndjson
agg/year=2026/day=12-12/hour=10/minute-04.ndjson
agg/year=2026/day=12-12/hour=10/minute-05.ndjson
```

| Output | Publication policy | Size and trade-off |
|---|---|---|
| `raw/` | Keep the current hour's bytes in checkpointed state. Every 15 seconds, replace that hour's key if new visits arrived. Flush remaining bytes when the hour changes and on a controlled shutdown. | Up to 24 distinct keys per full day. At 150 bytes per visit and even traffic, about 625 KB per hour. A hot hour can be larger. |
| `agg/` | One create-only object for each populated event minute, containing all its postcode rows. Readers can fetch a specific minute by key. | Up to 1,440 keys/day. Around 69 events per average minute at the ceiling, often fewer distinct postcodes. |

**One raw file per hour means one visible key with several writes.** S3 replaces the complete value. With continuous traffic, a 15-second refresh can make 240 PUTs per hour and rewrite roughly 75 MB per average hour under the size assumption above. Keep versioning off for the disposable data bucket, or expire noncurrent versions. A literal single PUT per hour would leave the first visits invisible for almost an hour. Keep the refresh interval configurable.

**Why use a small S3 writer?** Flink's standard `FileSink` produces part files around rolling policies and checkpoints. Deterministic filenames and a single minute object are easier to demonstrate here by publishing small completed buffers through the AWS SDK. Keep writes synchronous at this scale. Set timeouts, retry transient failures and fail the job if a required write cannot be confirmed.

- **Raw** — Store the highest included source offset and a content digest in S3 object metadata. On recovery, read the existing metadata. Skip older snapshots, accept identical retries and fail on equal-offset content conflicts. Guard replacements with the current ETag and initial creates with `If-None-Match: *`. Re-read on a conditional conflict. Preserve the complete active-hour buffer across checkpoints.
- **Aggregate** — Create the deterministic minute key with `If-None-Match: *`. When it exists, compare the canonical content digest. An identical replay succeeds. A different result triggers an alarm and leaves the original file available for diagnosis.
- **Failure boundary** — A PUT can finish before a checkpoint completes. Idempotent publication handles replay independently of Flink's state guarantees. Test a crash in that interval. The two jobs can temporarily show different progress. If the pinned emulator lacks a conditional operation, test the emulator's single-writer path explicitly and run the conditional conflict test against AWS before claiming parity.

Plain NDJSON is easy to inspect and compare at this scale. A later analytical workload could compact closed hours into Parquet. Iceberg would help with versioned historical corrections, and Fluss would serve continuously maintained tables. Neither adds a necessary capability to this demo. [Flink file sink lifecycle](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/datastream/filesystem/) · [S3 conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html)

## 6. One Terraform configuration and two launch paths

Keep one root at `infra/` with a validated `target` of `local` or `aws`. Derive `use_managed_services = var.target == "aws"` once. Use the same storage module, application config template, topic definition and build artefacts. Gate AWS-only modules using `for_each` or `count`. Keep state, credentials and working directories isolated.

| Concern | Local target | AWS target |
|---|---|---|
| Provider | Dummy credentials, explicit LocalStack S3 endpoint, path style and local-only account/metadata checks disabled. Supply no real credentials. | OIDC deployment role, real endpoints, expected account ID allowlist and region check. Reject emulator endpoints. |
| Shared resources | Terraform creates the data bucket. Compose supplies Kafka, Flink and the generator. | Terraform creates the data bucket, VPC, MSK, two Flink apps, generator task definition, IAM and observability. |
| Topic setup | One-shot AdminClient container creates or verifies the topic. | Run the same initialiser once as a Fargate task inside the VPC, using a separate administrative role. |
| State | Local backend in a named volume, with a matching LocalStack data lifecycle. Reset both together for a clean run. | Encrypted, versioned S3 state bucket with locking. Keep bootstrap resources outside the disposable application stack. |

Use a tiny launcher to select a backend declaration in an isolated working directory before `terraform init`. Terraform backend type is resolved at initialisation. Keep the resource configuration identical in both paths. [Terraform backend configuration](https://developer.hashicorp.com/terraform/language/backend) · [S3 state locking](https://developer.hashicorp.com/terraform/language/backend/s3) · [Terraform with LocalStack](https://docs.localstack.cloud/aws/connecting/infrastructure-as-code/terraform/)

### Laptop launch contract

These are the commands the implementation should expose from a fresh clone. The repository should contain the defaults.

```bash
docker compose up --build -d --wait
docker compose run --rm verify
docker compose down
```

The first command starts S3 and Kafka, runs Terraform and topic setup, submits both jobs, waits for readiness and starts a **bounded fixture**. Provision Grafana at `http://localhost:3000` and Flink at `http://localhost:8081`. Have `verify` wait for the expected S3 keys with a timeout and return a nonzero exit code on mismatches. A completed fixture should leave its results available. Use an explicit clean-demo reset for disposable volumes and a separate resume command for retained state.

Use `docker compose run --rm -e MODE=live -e DUPLICATE_PERCENT=10 generator` for an independent live run after the fixture completes. Provide equivalent one-shot administration commands for saving, stopping and resubmitting each job without restarting its peer.

### AWS launch and cleanup

**One-time setup.** Use a temporary authenticated AWS session and a separate Terraform bootstrap module for the state bucket, artefact bucket, ECR repository and GitHub OIDC role. Scope the trust to the specific repository and protected deployment environment. Record the expected account and region in GitHub environment configuration. The laptop demo has no dependency on this bootstrap.

**One manual workflow per operation.** Expose `deploy`, `run-generator`, `update-raw`, `update-agg`, `verify` and `destroy` through a single GitHub Actions dispatch input. Serialise operations for the same stack. Keep the steps below inside the workflow.

1. Build and test immutable artefacts. Check the AWS caller and region before publishing. Push the generator image and upload both JARs by content hash. Record the release manifest.
2. Initialise the AWS backend, check caller identity, plan and apply the shared configuration. Create the managed applications in a stopped state. Discover the private broker endpoints, run topic setup and verify the timestamp policy.
3. Start the two applications, wait for healthy jobs, then run the bounded generator. Test the outputs against the same fixture expectations. Print dashboard links, key names, release SHA and expiry time in the workflow summary.
4. For an independent update, change only the chosen artefact reference, preserve the other deployed versions, snapshot the affected application and restore it. With traffic flowing, confirm its peer keeps the same job ID and continues consuming.
5. On destroy, stop the generator, flush the jobs, stop both applications and remove the disposable stack. Empty only the explicitly tagged test bucket under the destroy policy. Check for surviving MSK clusters, applications, tasks, network interfaces, log groups and objects. Report any residue, including persistent bootstrap resources.

For a personal account, default to **automatic cleanup after the smoke demo** using an always-run workflow step. Allow an explicit interview session with an expiry time. Include a scheduled cleanup check for expired stacks and retain manual destroy as a fallback. MSK Serverless incurs cluster-hour charges while provisioned. Stopping generation alone leaves chargeable services running. [MSK pricing](https://aws.amazon.com/msk/pricing/) · [GitHub OIDC for AWS](https://docs.github.com/en/actions/how-tos/secure-your-work/security-harden-deployments/oidc-in-aws) · [Terraform managed Flink resource](https://registry.terraform.io/providers/hashicorp/aws/latest/docs/resources/kinesisanalyticsv2_application)

## 7. Extra mile — observability, security and automation

### Dashboards and live queries

Build two provisioned dashboards. **Generator** shows what was sent and acknowledged. **Pipeline** shows each consumer's progress, raw snapshot age, last published minute, publication delay, accepted counts, duplicates, late visits, invalid records and checkpoint health. Label intended injections separately from observed outcomes. Avoid user, event ID and URL metric labels.

Collect local Flink and producer metrics with Prometheus and refresh Grafana every five seconds. In AWS publish Flink custom metrics under the `KinesisAnalytics` group and generator metrics via CloudWatch Embedded Metric Format in task logs. Use the native CloudWatch refresh cadence. Keep comparable names and panels in both deployments. [Managed Flink custom metrics](https://docs.aws.amazon.com/managed-flink/latest/java/monitoring-metrics-custom.html)

**DuckDB recommendation.** Start with `verify` as a short-lived container. For a live data view, add an optional `watch` profile that reruns the same checks every 15 seconds and exposes a small set of Prometheus gauges, including last checked minute and rows per file. Fetch each current raw snapshot in one GET before querying to avoid reading across object replacements. Cache closed minutes. Use the same reader from the laptop with a temporary, scoped role for AWS. Keep the main dashboards independent of this component.

For a known fixture, point DuckDB at the downloaded hour and minute files and compare by postcode. This example uses just the two local snapshots, with valid JSON from the fixture. A raw-only postcode must also appear in the comparison.

```sql
SET TimeZone = 'UTC';
WITH raw_counts AS (
    SELECT postcode, count(*) AS raw_views
    FROM read_ndjson('hour-10.ndjson')
    WHERE to_timestamp("timestamp") >= TIMESTAMPTZ '2026-12-12 10:04:00+00'
      AND to_timestamp("timestamp") <  TIMESTAMPTZ '2026-12-12 10:05:00+00'
    GROUP BY postcode
),
live_counts AS (
    SELECT postcode, pageviews AS live_views
    FROM read_ndjson('minute-04.ndjson')
)
SELECT postcode, coalesce(raw_views, 0) AS raw_views,
       coalesce(live_views, 0) AS live_views,
       coalesce(raw_views, 0) - coalesce(live_views, 0) AS gap
FROM raw_counts FULL OUTER JOIN live_counts USING (postcode)
ORDER BY postcode;
```

For the clock-relative demo, generate the UTC bounds and filenames from the fixture manifest. Include the next intake hour for cross-hour delays. The gap is observable once both jobs have caught up. It can include late visits and records rejected by validation. Raw payloads alone do not reveal broker arrival time. Use the fixture ledger and observed metrics for an exact live expectation. [DuckDB JSON reader](https://duckdb.org/docs/stable/data/json/loading_json) · [S3 support](https://duckdb.org/docs/current/core_extensions/httpfs/s3api)

### Alerts

Use the following starting thresholds as explicit demo settings. Apply them to the aggregation consumer's incoming **business deliveries**, excluding progress records. Take counter increases over the same interval and handle resets. Keep the raw job's duplicate metric separate so a single resend is counted once per consumer.

| Signal | Initial rule | Demonstration |
|---|---|---|
| Duplicate or late rate | Separate warnings above 5% for each over five minutes with at least 50 deliveries | Run seeded duplicates or deliberately miss the cutoff for a sustained interval. |
| Invalid data or producer errors | At least three invalid records or three failed sends in five minutes | Supply a controlled invalid fixture or simulate failed sends in a test. |
| Availability | Required job absent, consecutive checkpoint failures, repeated S3 write failures or sustained consumer lag | Stop one job and show its peer still working. A bounded generator that has finished is healthy. |
| Freshness | Changed raw data unpublished for 45 seconds, or a populated minute pending more than 30 seconds after cutoff | Pause the writer in a test. Suppress data-freshness alarms when there is no pending work. |

Use Grafana's alert state locally and CloudWatch alarms with an optional confirmed SNS subscription on AWS. Include a short demo profile with lower sample thresholds so the reviewer can see an alert fire and recover in one session.

### Security and automation

- Bind the UIs only to loopback, keep Kafka internal and use synthetic data. Log reason codes and offsets. Keep user IDs, URLs, raw values, credentials and Terraform state out of Git and application logs.
- Block S3 public access and enforce encryption and TLS in AWS. Give the producer topic write access and required idempotent-producer permissions. Give each job its own topic/group permissions and read/write access only to its prefix for publication checks. Limit ordinary dashboard readers to aggregates. A separate verification role can read both demo prefixes.
- Run pull-request builds with read-only repository permissions, pinned actions, Java tests, Terraform validation and secret scanning. Test Kafka and Flink in containers with local output fixtures in hosted CI. Reserve LocalStack integration for the laptop. Restrict AWS deployment and destroy to trusted workflow runs.
- Include both deployment diagrams, example files, exact commands, failure recovery and tested environments in the public README. Include the real-time contract verbatim and a short explanation of the bounded duplicate guarantee.

## 8. Implementation order and acceptance tests

| Stage | Deliverable | Exit criterion |
|---|---|---|
| 1. Prove the deployment assumptions | Pin the token-free image, Terraform provider, Kafka settings, Flink runtime and SDK. | On a clean laptop, Compose creates an S3 bucket, verifies conditional PUT behaviour and reads a Kafka record with a header and broker append time. |
| 2. Generator and shared envelope | Implement seeded traffic, delays, duplicates, clocks, pause and bounded exit. | A test verifies same-ID retries, different-ID repeat visits, exact JSON bytes and progress exclusion. |
| 3. Raw job | Implement its independent source, state, hourly writer and snapshot refresh. | A pageview is readable during the current hour. Simulate rollover using a test clock. A retry after PUT cannot regress the visible object. |
| 4. Aggregation job | Implement the minute map, duplicate state, cutoff, canonical output and metrics. | Boundary tests at +4.999 seconds and +5.000 seconds produce the expected rows. One object contains every postcode for the minute. |
| 5. Demo and bonus | Add dashboards, alerts, DuckDB checks, restart tests and documented commands. | A reviewer can run the fixture, observe the late and duplicate metrics, inspect the files and see a clean verification result. |
| 6. AWS parity | Bootstrap, deploy, smoke test, update one component and destroy. | The same fixture passes with MSK and real S3. Record the region and release, confirm role separation and verify cleanup. |

### One-minute interview fixture

Use the next suitable UTC minute in the demonstration. The fixed example below is for **12 December 2026**. The letters represent UUIDs. Send all visits in the same intake hour. Continue progress records until the cutoff has passed and all scheduled deliveries have been acknowledged. The verifier waits for both files independently.

| ID | Postcode | Event time | Broker arrival | Outcome |
|---|---|---|---|---|
| A | SW19 | 10:04:42 | 10:04:42 | Retain and count |
| A | SW19 | 10:04:42 | 10:04:43 | Same ID and bytes, suppress duplicate |
| B | SW19 | 10:04:42 | 10:04:44 | Identical payload with a new ID, count again |
| C | EC2 | 10:04:57 | 10:04:57 | Retain and count |
| D | SW19 | 10:04:58 | 10:05:03 | Retain and count within grace |
| E | SW19 | 10:04:59 | 10:05:07 | Retain in raw and increment late metric |

**After both jobs catch up, expect** six business deliveries, five raw rows, one duplicate per consumer, one late visit in the aggregation job and one minute object containing two rows. SW19 has three live visits and four raw visits. EC2 has one in each. The live total is four. For a live integration run, verify actual broker timestamps and report a timing miss if the fixture crossed a boundary unexpectedly.

**Recovery test.** Inject a failure after a successful S3 PUT and before the next checkpoint. Restore the affected job from its preceding checkpoint and compare bytes, keys and counts against an uninterrupted run. Also stop only the aggregate job, continue producing, then restore it and show that a visit appended before the deadline still counts. Test the reverse with the raw job paused. Use an isolated run for destructive fault injection.

## 9. Keep for the interview

- **Scaling.** Increase Kafka partitions, source parallelism and Flink slots together. Keep `user_id` for per-user distribution, repartition by `event_id` for deduplication and by `postcode` for windowing. Replace the single minute map with distributed counters. Address hot postcodes, per-partition watermark progress, idle partitions and the cost of gathering a single output file.
- **Late corrections.** A future hourly batch could re-read the affected raw intake hours, group by event minute and publish corrected versions. Exact deduplication beyond the one-hour horizon would need retained identity metadata or a longer guarantee. Keep corrections out of the live implementation.
- **Further simplification.** If the evaluator accepts multiple part files per interval, the standard checkpoint-aware Flink file sink removes the custom object writer. If there is only time for one extra demonstration, prioritise recovery and independent job restarts over a second dashboard technology.
