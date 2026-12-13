# pageview-streaming

Real-time pageview pipeline on **Kafka, Apache Flink and S3**. A generator produces pageviews into one Kafka
topic. Two independent Flink jobs consume it:

- **raw stream**: archives the original pageview bytes, unchanged, into one NDJSON object per hour;
- **postcode aggregation stream**: publishes the number of pageviews per postcode for each UTC minute.

The whole thing runs on a laptop with Docker only. S3 is emulated by LocalStack and provisioned by Terraform.
The same Terraform root has an `aws` target for the later personal-account deployment.

```json
{"user_id":1234,"postcode":"SW19","webpage":"www.website.com/index.html","timestamp":1611662684}
```

## Real-time contract

The exercise asks for one-minute counts. Five seconds is the demo's configurable trade-off between
publishing quickly and waiting for delayed visits.

> A pageview belongs to the UTC minute when the visit occurred. The live count accepts it if Kafka appends it
> before the end of that minute plus five seconds. Set `GRACE_SECONDS` to change the wait. A visit for 10:04:58
> arriving at 10:05:04 counts toward 10:04. At 10:05:05 that minute is closed. Later arrivals are counted in a
> metric and preserved in the raw archive. Publication follows the cutoff and includes any consumer lag, clock
> progress and S3 write time.

**Duplicates.** Every logical visit carries a UUID in the Kafka header `event_id`, created once by the
producer. Both jobs suppress a repeated `event_id` seen within **one hour** of its first broker append
(checkpointed state, event-time cleanup). Identical payloads with different ids are separate visits and are
both counted. A resend after the hour can appear again in raw and normally misses its live minute anyway.

## Architecture

```mermaid
flowchart TD
    C["docker compose up"] --> T["Terraform container (target=local)"]
    T --> B["LocalStack S3 bucket"]
    G["pageview-generator"] --> K["Kafka KRaft · topic pageviews · 1 partition · LogAppendTime"]
    K -->|group raw-v1| R["Flink job · pageview-raw-stream"]
    K -->|group agg-v1| A["Flink job · pageview-postcode-agg-stream"]
    R -->|raw/| B
    A -->|agg/| B
    B --> D["pageview-monitoring · DuckDB verify / watch"]
    G -.-> M["Prometheus"]
    R -.-> M
    A -.-> M
    D -.-> M
    M --> V["Grafana dashboards and alerts"]
```

Each job reads the topic directly, owns its state and can be stopped, upgraded or restored while the other
keeps running.

```mermaid
flowchart TD
    S["Kafka record + broker timestamp"] --> P{"Progress record?"}
    P -->|Yes| T["Advance stream time only"]
    P -->|No| U{"event_id seen in the last hour?"}
    U -->|Yes| D["duplicates metric"]
    U -->|No| R["Raw job · append original bytes to the hour buffer"]
    U -->|No| V{"Aggregate job · valid pageview?"}
    V -->|No| X["invalid metric"]
    V -->|Yes| C{"Broker append before minuteEnd + grace?"}
    C -->|Yes| A["One-minute window with a count per postcode"]
    C -->|No| L["late metric"]
    A --> F["Sort and publish one minute file"]
```

### Modules

| Module | What it is |
|---|---|
| `pageview-generator` | Seeded producer. `MODE=live` (the always-on default) produces steady traffic with optional duplicates and delays until the stack is destroyed. `MODE=fixture` plays the one-minute interview fixture and writes a ledger. Also does topic setup (`COMMAND=topic-init`). |
| `pageview-raw-stream` | Flink job: dedup → append the original value bytes + LF to the current **broker-arrival** hour. Refreshes that hour's object every 15 s when it changed. |
| `pageview-postcode-agg-stream` | Flink job: dedup → validate → count per postcode in one-minute UTC buckets → one create-only object per populated minute at `minuteEnd + GRACE_SECONDS`. |
| `pageview-monitoring` | Independent DuckDB verifier (`verify`) and live checker (`watch`), plus Prometheus config, Grafana dashboards and alert rules. |
| `pageview-common` | Shared library: Kafka envelope, pageview contract and parser, dedup rule, S3 key layout, idempotent object writer. |
| `infra/` | Terraform: one root with `target = local | aws`. The launcher picks the backend per target. |

### Output layout

```text
raw/year=2026/day=12-12/hour-10.ndjson              one object per UTC broker-arrival hour, refreshed every 15 s
agg/year=2026/day=12-12/hour=10/minute-04.ndjson    one object per populated UTC event minute, written once
fixtures/latest.json                                ledger of the last fixture run (used by verify)
```

An aggregate object contains one row per postcode, sorted by postcode:

```json
{"postcode":"EC2","window_start":"2026-12-12T10:04:00Z","pageviews":1}
{"postcode":"SW19","window_start":"2026-12-12T10:04:00Z","pageviews":3}
```

## Quick start

Prerequisite: Docker with Compose v2, about 4 CPUs and 8 GB for Docker. Nothing else: Maven, the JDK,
Terraform and DuckDB all run in containers.

```bash
docker compose up --build -d --wait     # build (runs unit tests), provision S3, start Kafka and Flink, submit both jobs, start live traffic
docker compose run --rm fixture         # play the one-minute interview fixture (live traffic pauses for its minute)
docker compose run --rm verify          # check the fixture outputs; non-zero exit on a mismatch
docker compose down                     # stop; volumes are kept and the next `up` resumes both jobs
```

The generator runs live traffic (`RATE_PER_SEC`, default 1 visit/s) from `up` until `down`. Compose retries
up to three times if it crashes. By default, 0.05% of visits
are resent with the same `event_id` (`DUPLICATE_PERCENT`), and 0.05% are delayed by 70 s (`LATE_PERCENT`,
`DELAY_SECONDS`). A 70 s delay always misses the minute's cutoff, so each delayed visit is archived in raw and
counted as late, not live. At 1 visit/s that is about two duplicates and two late visits per hour.

- Flink UI: http://localhost:8081
- Grafana: http://localhost:3000 (anonymous viewer; admin/admin). Dashboards **Pipeline** and **Generator**.
- Prometheus: http://localhost:9090
- S3 (LocalStack): bucket `pageview-streaming-local` at `http://localhost:4566`; see [Browsing the output in local S3](#operating-the-pipeline)

All ports bind to `127.0.0.1`. Kafka is internal to the Compose network.

### The one-minute fixture

`docker compose run --rm fixture` starts a second, short-lived generator in fixture mode. It pauses the live
generator, which keeps sending progress records while paused. It then plays the script below in the next whole
UTC minute M (never :59), writes the ledger to `fixtures/`, and resumes the live generator. Minute M therefore
holds fixture visits only, so the expected outputs are exact.

| ID | Postcode | Event time | Broker arrival | Outcome |
|---|---|---|---|---|
| A | SW19 | M:42 | M:42 | count |
| A | SW19 | M:42 | M:43 | same id and bytes: duplicate, suppressed |
| B | SW19 | M:42 | M:44 | identical payload, new id: count |
| C | EC2 | M:57 | M:57 | count |
| D | SW19 | M:58 | M+1:03 | count, within grace |
| E | SW19 | M:59 | M+1:07 | late: raw only, `late_visits` metric |

Expected: six business deliveries, five raw rows, one duplicate per consumer, one late visit, one minute object
with two rows (`EC2 1`, `SW19 3`). `verify` prints the ledger with the observed broker times, compares both
objects byte for byte and runs an independent DuckDB recount:

```text
PASS  agg/year=2026/day=12-12/hour=12/minute-45.ndjson holds 2 rows as expected
PASS  raw holds the 5 unique fixture visits byte for byte (duplicate suppressed)

  DuckDB recount for the fixture minute
  postcode raw_views live_views   gap
  EC2              1          1     0
  SW19             4          3     1

PASS  raw minus live = 1, equal to the late visits in the ledger
RESULT: PASS
```

If the laptop was too slow and a delivery crossed a boundary differently from the design, `verify` reports a
**timing miss** and checks against the observed broker times instead.

## Operating the pipeline

**Traffic**

```bash
# change the always-on traffic, e.g. faster, or without duplicates and delays
RATE_PER_SEC=5 DUPLICATE_PERCENT=10 LATE_PERCENT=10 docker compose up -d --wait generator
DUPLICATE_PERCENT=0 LATE_PERCENT=0 docker compose up -d --wait generator

# extra, bounded traffic next to it
docker compose run --rm --no-deps -e MODE=live -e DURATION_SECONDS=600 -e IDLE_AFTER_COMPLETION=false generator

# pause and resume the running generator (progress records keep stream time moving while paused)
docker compose exec generator curl -fsS -X POST localhost:9400/pause
docker compose exec generator curl -fsS -X POST localhost:9400/resume
docker compose exec generator curl -fsS localhost:9400/status

# a new fixture run
docker compose run --rm fixture && docker compose run --rm verify
```

**Browsing the output in local S3.** LocalStack Community has no web browser, so use the AWS CLI against the
emulator. The bucket is `pageview-streaming-local` and the credentials are dummy values.

```bash
export AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test AWS_DEFAULT_REGION=eu-west-2
alias s3l='aws --endpoint-url=http://localhost:4566 s3'
B=s3://pageview-streaming-local

s3l ls $B/                                      # raw/, agg/, fixtures/
s3l ls $B/raw/ --recursive                      # one object per broker-arrival hour
s3l ls $B/agg/ --recursive                      # one object per populated minute
s3l cp $B/agg/year=2026/day=12-12/hour=22/minute-07.ndjson -    # print an object
s3l cp $B/fixtures/latest.json -                # ledger of the latest fixture run

# raw snapshot metadata: highest included Kafka offset, record count, SHA-256
aws --endpoint-url=http://localhost:4566 s3api head-object \
  --bucket pageview-streaming-local --key raw/year=2026/day=12-12/hour-22.ndjson --query Metadata
```

Without the AWS CLI on the host, run it in a container on the Compose network:

```bash
docker run --rm --network pageview-streaming_default \
  -e AWS_ACCESS_KEY_ID=test -e AWS_SECRET_ACCESS_KEY=test -e AWS_DEFAULT_REGION=eu-west-2 \
  amazon/aws-cli:2.27.50 --endpoint-url=http://localstack:4566 s3 ls s3://pageview-streaming-local/ --recursive
```

To query with SQL, copy a prefix down and read it with DuckDB (`brew install duckdb`):

```bash
s3l cp $B/agg ./out/agg --recursive
duckdb -c "select window_start, postcode, pageviews from read_ndjson('out/agg/**/*.ndjson') order by 1, 2"
```

A minute object appears about `GRACE_SECONDS` after its minute ends. The current raw hour object is
rewritten every 15 s while new visits arrive. LocalStack does not persist data, so after `docker compose down`
the bucket starts empty.

**Jobs.** Each command acts on one job by its id; the other job is untouched.

```bash
docker compose run --rm admin status
docker compose run --rm admin savepoint agg     # savepoint, keep running
docker compose run --rm admin stop agg          # stop with a savepoint
docker compose run --rm admin submit agg        # resubmit from the newest savepoint or retained checkpoint
docker compose run --rm admin cancel raw        # cancel; its last checkpoint is retained
docker compose run --rm admin fresh raw         # forget saved state; next submit starts from the group offsets
scripts/demo-independent-restart.sh 75 agg      # scripted demo: stop agg under live traffic, show raw keeps going, restore agg
```

**One-time upgrade from the original counter**

Skip this section on a fresh checkout or a normal window job restart. The new window cannot read the old
counter's open buckets. Pause visits while keeping progress records running. Wait until
`generator_pending_sends`, Kafka consumer lag and `flink_taskmanager_job_task_operator_open_minutes`
are all zero. Check the last populated minute in S3. Migrating before this point would lose its count.

```bash
docker compose exec generator curl -fsS -X POST localhost:9400/pause
# Wait for the checks above before stopping the old job.
docker compose run --rm --no-deps admin stop agg
docker compose build admin
docker compose run --rm --no-deps -e MIGRATE_DRAINED_COUNTER=true admin submit agg
docker compose exec generator curl -fsS -X POST localhost:9400/resume
```

The flag allows Flink to skip unmatched state for this submission. Kafka offsets and deduplication
state restore from the savepoint. Confirm a new checkpoint completes before restarting again. Leave the
flag unset on future submissions so Flink checks every operator.

**Lifecycle**

| Command | Effect |
|---|---|
| `docker compose down` then `up -d --wait` | Resume: Kafka log, Flink checkpoints and Terraform state are kept. Both jobs restart from their newest retained checkpoint. |
| `docker compose down -v` | Clean-demo reset: all volumes are removed. |

Compose uses `SIGKILL` for the Flink containers because graceful shutdown of a non-HA session cluster
deletes the jobs' checkpoints. Recovery assumes Kafka still has the checkpointed offsets. An abrupt
laptop shutdown can truncate the single broker's log and cause a replay from the earliest available
offset. Use `docker compose down` before switching off the laptop. LocalStack Community storage is
temporary. After a restart, historical S3 files can be missing even when both Flink jobs resume.

**Monitoring**

```bash
docker compose --profile watch up -d watch      # DuckDB recount every 15 s, allowing one minute for raw to catch up
ALERT_PROFILE=demo docker compose up -d grafana # alert thresholds over 1 min and >= 5 deliveries, to see alerts fire quickly
```

Alerts (Grafana, provisioned): duplicate and late rate above 5% (at least 50 deliveries in 5 min), three or
more invalid records or producer send failures, a job not running, checkpoint failures, repeated restarts,
sustained consumer lag, raw data unpublished for 45 s, a populated minute still pending 30 s after its cutoff,
an aggregate publish conflict and on-time visits reaching an already closed minute. Data-freshness alerts stay quiet when nothing is pending, so a finished
bounded generator is healthy.

The dashboard and alert measure late arrivals against the Kafka append deadline. The job counter
`late_visits` includes all late rejections, so these queries subtract `late_after_close_before_cutoff`.
That subset appears separately in **Aggregation outcomes**. Investigate a replay, offset reset or
backwards broker clock if it rises. The rate covers five minutes and can swing when few deliveries remain.

## How it works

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
idempotent:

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

## Testing

| Level | What | How |
|---|---|---|
| Unit | Parser, cutoff at +4.999 s and +5.000 s, overdue gauge on restore, deduplication without a watermark, deterministic files and replay | Docker build or `mvn test` |
| Pipeline | Interview fixture and a burst of late visits with periodic watermarks disabled | `AggregationPipelineTest` |
| Integration | Kafka Testcontainers and Flink MiniCluster for both jobs. Restore an open window with a new grace period and close it with only a heartbeat | `docker compose run --rm it` or `mvn verify -Pit` |
| End to end | LocalStack S3 and DuckDB verification | `docker compose up --build -d --wait && docker compose run --rm fixture && docker compose run --rm verify` |
| Recovery | stop one job with a savepoint under live traffic, peer keeps its job id, restored job publishes the paused minutes | `scripts/demo-independent-restart.sh` |

CI (`.github/workflows/ci.yml`) runs the Java and integration tests, Terraform fmt/validate, the image build
and a gitleaks secret scan. It uses read-only permissions and actions pinned by commit SHA.

## Security

- Synthetic data only. Logs carry offsets and reason codes, never payloads, user ids, URLs or event ids.
- UIs bind to loopback; Kafka has no host port; LocalStack runs S3 only, with dummy credentials and no Docker socket.
- Containers run as non-root users. Images and the LocalStack digest are pinned.
- Terraform: public access block, bucket-owner-enforced ownership, SSE, and a TLS-only bucket policy on AWS.
- Planned for AWS: MSK with IAM auth and TLS, a separate role per job scoped to its own prefix, a verification
  role that can read both prefixes, and an aggregate-only reader role.

## AWS (next stage)

`infra/` already validates `target` and derives `use_managed_services`. The AWS-only modules (VPC, MSK
Serverless, two Managed Flink applications, the Fargate generator, IAM, CloudWatch and SNS) and the GitHub OIDC
workflows will be added and gated on that flag. The job jars and generator image are unchanged between targets.
Kafka client settings pass through `KAFKA_PROPERTY_*` variables, for example for MSK IAM. As locally, the
generator will run as a long-lived live-mode service (Fargate, desired count 1) from `apply` until `destroy`.

## Versions and tested environment

Java 17 · Flink 2.3.1 · flink-connector-kafka 5.1.0-2.3 · Kafka 4.3.2 (KRaft) · AWS SDK 2.60 ·
Terraform 1.17.3 with hashicorp/aws 6.75 · LocalStack 4.14.0 (last token-free Community image) · DuckDB 2.0.1
JDBC · Prometheus 3.17 · Grafana 13.1.

Tested on macOS (Apple silicon) with Docker Engine 29.10 and Compose 5.8, 10 CPUs and 8 GB for Docker.

## Design notes

See [`docs/Pageviews-Implementation-Plan.md`](docs/Pageviews-Implementation-Plan.md) for the
full plan and [`docs/pageviews-architecture.md`](docs/pageviews-architecture.md) for the
earlier architecture decision.
