# Deploy and test locally

Use Docker with Compose v2 or later. Allow about four CPUs and 8 GB of memory for Docker. Run commands from the repository root. The containers include Java, Maven, Terraform and DuckDB. Leave AWS profiles and real keys out of Compose. The Terraform image uses a local backend at `/state/terraform-local.tfstate` and an explicit LocalStack endpoint.

## Start and verify

```bash
docker compose up --build -d --wait
docker compose run --rm admin status
docker compose run --rm fixture
docker compose run --rm verify
```

Compose runs unit tests during the build, provisions the LocalStack bucket with Terraform, creates one Kafka partition and submits three Flink jobs on a three-slot task manager: raw and aggregation first, then the generator. Check that all three are running. The generator job produces the live traffic. Leave the stack up for the steps below.

| Open locally | What to check |
| --- | --- |
| [Flink](http://localhost:8081) | Three jobs (generator, raw, postcode), one task slot each, completed checkpoints |
| [Dashboard](http://localhost:8082) | Latest minute, raw and live totals, gap, leader and top ten postcodes |
| [Grafana](http://localhost:3000) | Pipeline and Generator dashboards, anonymous viewer |
| [Mailpit](http://localhost:8025) | Alert mail |
| [Prometheus](http://localhost:9090) | Scrape targets and counters |
| [LocalStack](http://localhost:4566/_localstack/health) | S3 health, using dummy credentials |

All host ports bind to loopback. Kafka stays on the Compose network. Treat the Grafana demo login as public knowledge and keep the services off shared interfaces. The one-shot integration test mounts the Docker socket. Review the source before running it.

### The one-minute fixture

Start the fixture only while the generator is running. If the savepoint fails, the fixture aborts to keep the two traffic sources separate. `docker compose run --rm fixture` stops the generator job with a savepoint, plays the script below in the next whole
UTC minute M (never :59) with its own progress records, writes the ledger to `fixtures/` and resubmits the generator
job from the savepoint. Minute M therefore holds fixture visits only, and the expected outputs are exact. Visits the
generator was holding back are released after the resubmit with their original event times, so they are late for
their own minutes and never land in M.

| ID | Postcode | Event time | Broker arrival | Outcome |
|---|---|---|---|---|
| A | SW19 | M:42 | M:42 | count |
| A | SW19 | M:42 | M:43 | duplicate with the same ID and bytes |
| B | SW19 | M:42 | M:44 | count the same payload with a new ID |
| C | EC2 | M:57 | M:57 | count |
| D | SW19 | M:58 | M+1:03 | count, within grace |
| E | SW19 | M:59 | M+1:07 | late, raw only, `late_visits` metric |

Expect six business deliveries, five raw rows, one duplicate per consumer, one late visit, one minute object
with two rows (`EC2 1`, `SW19 3`). `verify` prints the ledger with the observed broker times, compares both
objects byte for byte and runs an independent DuckDB recount.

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

## Change the traffic

The generator schedules each visit two checkpoint intervals ahead. With ten-second checkpoints, allow about 20 seconds before the first ordinary visit, plus startup time. Heartbeats continue during warm-up. A checkpoint stores each planned timestamp before delivery, so restoring that checkpoint reproduces the same bytes and ID.

The generator job reads `TPS` (whole visits per second, 1 to 50, default 1), `LATE_PERCENT` (default 0.1), `LATE_DELAY_MINUTES` (whole minutes, 1 to 30, default 2), `DUPLICATE_PERCENT` (default 0.1) and `SEED` (default 1). Percentages are 0 to 100 with at most three decimals. Held-back visits wait in checkpointed state and keep their event time. Duplicates repeat the same `event_id` and bytes. Postcodes come from a curated catalogue of 269 districts with a skewed popularity, so there is a clear leader and a long tail. Invalid combinations, for example more than 20,000 visits pending at once, stop the job before it is submitted. `GRACE_SECONDS=5` is the aggregation wait.

Traffic settings are read at submission, so stop the generator with a savepoint and resubmit it with new values. Its sequence and pending visits resume from the savepoint.

```bash
docker compose run --rm admin stop gen
TPS=5 LATE_PERCENT=10 DUPLICATE_PERCENT=10 docker compose run --rm admin submit gen
# without anomalies
docker compose run --rm admin stop gen
LATE_PERCENT=0 DUPLICATE_PERCENT=0 docker compose run --rm admin submit gen

# a new fixture run
docker compose run --rm fixture && docker compose run --rm verify
```

A stopped generator also stops progress records, so the aggregation holds its last open minute until traffic returns. The dashboard and the `Generator job not running` alert show this.

## Inspect the local S3 objects

Optional, with the AWS CLI installed. Run this in a subshell. Use an empty destination on each export so previous runs cannot contaminate the recount.

```bash
(
  set -eu
  unset AWS_PROFILE AWS_SESSION_TOKEN AWS_DEFAULT_PROFILE
  export AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test AWS_REGION=eu-west-1
  export AWS_EC2_METADATA_DISABLED=true AWS_PAGER=""
  pageview_local_s3() { aws --endpoint-url=http://127.0.0.1:4566 s3 "$@"; }
  bucket=s3://pageview-streaming-local
  pageview_local_s3 ls "$bucket/" --recursive
  pageview_local_s3 cp "$bucket/fixtures/latest.json" -
  mkdir -p out
  dest=$(mktemp -d out/recount.XXXXXXXX)
  pageview_local_s3 cp "$bucket/raw/" "$dest/raw/" --recursive
  pageview_local_s3 cp "$bucket/agg/" "$dest/agg/" --recursive
  printf 'Recount directory %s\n' "$dest"
)
```

For a listing without a host AWS CLI, use a temporary container on the same network.

```bash
docker run --rm --network pageview-streaming_default \
  -e AWS_ACCESS_KEY_ID=test -e AWS_SECRET_ACCESS_KEY=test -e AWS_DEFAULT_REGION=eu-west-1 \
  amazon/aws-cli:2.27.50 --endpoint-url=http://localstack:4566 s3 ls s3://pageview-streaming-local/ --recursive
```

The current raw object refreshes about every 15 seconds when data changes. A minute file appears once stream time passes its cutoff and the S3 write completes. See [DuckDB SQL and expected totals](Monitoring.md#recount-downloaded-files).

## Stop and restore a consumer

The optional drill uses Bash, `curl` and `jq` on the host. Start with all three jobs running. It reads the Flink and Prometheus APIs on loopback unless `FLINK_REST_URL` or `PROMETHEUS_URL` is set. Use `agg` to pause aggregation or `raw` to pause the archive. Expect raw to keep publishing while aggregation stops with a savepoint. After restore, check that the lag falls, missing populated minutes appear and the peer's job ID stays unchanged.

```bash
scripts/demo-independent-restart.sh 75 agg
```

For individual operations, choose one command at a time. Use `submit` after `stop`. `cancel` falls back to checkpoints. **`fresh` discards the job's saved state** and can leave a partial minute. Reserve it for intentional resets.

```bash
docker compose run --rm admin status
docker compose run --rm admin savepoint agg     # savepoint, keep running (raw, agg or gen)
docker compose run --rm admin stop agg          # stop with a savepoint
docker compose run --rm admin submit agg        # resubmit from the newest savepoint or retained checkpoint
docker compose run --rm admin cancel raw        # cancel and retain the last checkpoint
docker compose run --rm admin fresh raw         # forget saved state and resume from group offsets next time
```

## Stop or reset

```bash
docker compose down
```

This keeps the Kafka log, Flink state and local Terraform volume. The next `docker compose up --build -d --wait` tries to resume from retained state. **LocalStack Community loses the objects** when its container is removed. Export before shutdown. To discard all project volumes, including saved state and the Maven cache, use `docker compose down -v` only for a deliberate clean reset.

Compose uses `SIGKILL` for the Flink containers because graceful shutdown of a non-HA session cluster
deletes the jobs' checkpoints. Recovery assumes Kafka still has the checkpointed offsets. An abrupt
laptop shutdown can truncate the single broker's log and cause a replay from the earliest available
offset. Shut down Compose before switching off the laptop.

## Testing

| Level | What | How |
|---|---|---|
| Unit | Parser, cutoff at +4.999 s and +5.000 s, overdue gauge on restore, deduplication without a watermark, deterministic files and replay | Docker build or `mvn test` |
| Pipeline | Six-delivery fixture and a burst of late visits with periodic watermarks disabled | `AggregationPipelineTest` |
| Integration | Kafka Testcontainers and Flink MiniCluster for all three jobs. Restore an open window with a new grace period and close it with only a heartbeat | `docker compose run --rm it` or `mvn verify -Pit` |
| End to end | LocalStack S3 and DuckDB verification | `docker compose up --build -d --wait && docker compose run --rm fixture && docker compose run --rm verify` |
| Recovery | stop one job with a savepoint under live traffic, peer keeps its job id, restored job publishes the paused minutes | `scripts/demo-independent-restart.sh` |

CI (`.github/workflows/ci.yml`) runs the Java and integration tests, Terraform fmt/validate, the image build
and a gitleaks secret scan. It uses read-only permissions and actions pinned by commit SHA.

## Versions and tested environment

Java 17 · Flink 2.3.1 · flink-connector-kafka 5.1.0-2.3 · Kafka 4.3.2 (KRaft) · AWS SDK 2.60 ·
Terraform 1.17.3 with hashicorp/aws 6.75 · LocalStack 4.14.0 (last token-free Community image) · DuckDB 2.0.1
JDBC · Prometheus 3.17 · Grafana 13.1.

Tested on macOS (Apple silicon) with Docker Engine 29.10 and Compose 5.8, 10 CPUs and 8 GB for Docker.

See [monitoring](Monitoring.md) for the DuckDB watcher, alerts and local email design. The [AWS deployment](AWS-Deployment.md) has a separate backend and lifecycle.
