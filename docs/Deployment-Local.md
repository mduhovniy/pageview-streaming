# Deploy and test locally

Use Docker with Compose v2 or later. Allow about four CPUs and 8 GB of memory for Docker. Run commands from the repository root. The containers include Java, Maven, Terraform and DuckDB. Leave AWS profiles and real keys out of Compose. The Terraform image uses a local backend at `/state/terraform-local.tfstate` and an explicit LocalStack endpoint.

## Start and verify

Run these commands from the repository root. The first run downloads the images and builds the project.

```bash
docker compose up --build -d --wait &&
docker compose run --rm -T admin status &&
docker compose run --rm -T verify
```

Compose runs unit tests during the build and provisions the LocalStack bucket with Terraform. The `topic-init` service uses the Kafka CLI to create `pageviews`, enforce `LogAppendTime` and reject a topic with more than one partition. Once setup succeeds, Compose submits the raw and aggregation jobs followed by the generator. Check that all three jobs are running.

| Open locally | What to check |
| --- | --- |
| [Flink](http://localhost:8081) | Three jobs (generator, raw, postcode), one task slot each, completed checkpoints |
| [Dashboard](http://localhost:8082) | Latest minute, raw and live totals, gap, leader and top ten postcodes |
| [Grafana](http://localhost:3000) | Pipeline and Generator dashboards, anonymous viewer |
| [Mailpit](http://localhost:8025) | Alert mail |
| [Prometheus](http://localhost:9090) | Scrape targets and counters |
| [LocalStack](http://localhost:4566/_localstack/health) | S3 health, using dummy credentials |

All host ports bind to loopback. Kafka stays on the Compose network. Treat the Grafana demo login as public knowledge and keep the services off shared interfaces.

### If a port is already allocated

The host ports in the table are shared across Compose projects. A second project can have a different network name and still collide with LocalStack on `127.0.0.1:4566`. When startup fails, a later `admin status` may print `Could not resolve host: jobmanager` because the JobManager never started.

```bash
docker compose ls --all
docker ps --filter publish=4566 --format 'table {{.Names}}\t{{.Ports}}'
lsof -nP -iTCP:4566 -sTCP:LISTEN
```

Substitute the port from the first error. If an earlier demo owns it, export any data you need, then run `docker compose down` from that project's directory with its original project name. Stop the incomplete project the same way and retry the whole block. See [stop or reset](#stop-or-reset) before discarding volumes.

### Verify the startup minute

On a fresh start the Flink generator reserves one UTC event minute for the same startup check used in AWS. It sends four distinct visits before the cutoff, repeats the first with the same ID and bytes, then sends a fifth distinct visit two seconds after the cutoff. Progress records advance stream time while it waits. Both consumers suppress the duplicate. The archive keeps all five distinct visits and the live count includes four.

`docker compose run --rm verify` reads the probe minute from Prometheus. It uses the original `SEED` to reproduce the five payloads and the expected postcode counts. It checks the bytes in the raw arrival hours and the sorted minute file, then recounts the minute independently with DuckDB. A successful check ends with `RESULT: PASS`. The default timeout is 300 seconds.

Run `verify` again at any time while the generator is running and the original objects are available. If you set a custom seed on startup, use the same value for verification. Restoring a checkpoint or savepoint resumes the job without repeating a completed probe.

To generate a new probe without discarding existing volumes, export any LocalStack objects you need, stop the current stack to release its ports, and use a new Compose project name.

```bash
docker compose down
project="pageview-check-$(date +%s)"
docker compose -p "$project" up --build -d --wait &&
docker compose -p "$project" run --rm -T verify
docker compose -p "$project" down -v
```

## Change the traffic

The generator schedules each visit two checkpoint intervals ahead. With ten-second checkpoints, allow about 20 seconds for the first scheduled delivery plus up to 80 seconds for the startup check before regular traffic begins. Heartbeats continue during warm-up. A checkpoint stores each planned timestamp before delivery, so restoring that checkpoint reproduces the same bytes and ID.

| Setting | Default | Effect |
| --- | --- | --- |
| `TPS` | 1 | Generate 1 to 1000 whole visits per second. The ceiling matches one Kinesis shard in AWS. |
| `LATE_PERCENT` | 0.1 | Hold back this percentage of visits, keeping their original timestamps. |
| `LATE_DELAY_MINUTES` | 2 | Keep delayed visits in checkpointed state for 1 to 30 whole minutes. |
| `DUPLICATE_PERCENT` | 0.1 | Repeat this percentage of visits with the same `event_id` and bytes. |
| `SEED` | 1 | Choose a repeatable mix of visitors and postcodes. |
| `GRACE_SECONDS` | 5 | Allow this many seconds after the minute ends before closing the count. |

Percentages range from 0 to 100 with up to three decimal places. At the default rate, about one visit in a thousand is delayed. The generator rejects settings that would hold more than 20,000 deliveries on average, including duplicates. Some of the [269 synthetic postcodes](../pageview-common/src/main/resources/io/pageview/common/traffic/postcodes.txt) are more popular than others so you can see a leader on the dashboard.

Traffic settings are read at submission, so stop the generator with a savepoint and resubmit it with new values. Its sequence and pending visits resume from the savepoint.

```bash
docker compose run --rm admin stop gen
TPS=5 LATE_PERCENT=10 DUPLICATE_PERCENT=10 docker compose run --rm admin submit gen
# without anomalies
docker compose run --rm admin stop gen
LATE_PERCENT=0 DUPLICATE_PERCENT=0 docker compose run --rm admin submit gen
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

Start with all three jobs running. Stop the aggregation with a savepoint, wait a minute or two, then resubmit it. Raw keeps publishing meanwhile. After the restore, check in Grafana that the lag falls, the missing minutes appear and the other jobs kept their IDs.

```bash
docker compose run --rm admin stop agg
sleep 75
docker compose run --rm admin submit agg
```

Run one command at a time. Use `submit` after `stop`. `cancel` falls back to checkpoints. **`fresh` discards the job's saved state** and can leave a partial minute. Reserve it for intentional resets.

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

This keeps the Kafka log, Flink state and local Terraform volume. The next `docker compose up --build -d --wait` tries to resume from retained state. **LocalStack Community loses the objects** when its container is removed. Export before shutdown. A restored generator may already have completed the probe, so use a [fresh project](#verify-the-startup-minute) to verify again if the old objects are gone. To discard all project volumes, including saved state and the Maven cache, use `docker compose down -v` only for a deliberate clean reset.

Compose uses `SIGKILL` for the Flink containers because graceful shutdown of a non-HA session cluster
deletes the jobs' checkpoints. Recovery assumes Kafka still has the checkpointed offsets. An abrupt
laptop shutdown can truncate the single broker's log and cause a replay from the earliest available
offset. Shut down Compose before switching off the laptop.

## Run CI locally

```bash
docker compose run --rm --no-deps -T it
```

CI uses the Maven container pinned in `compose.yaml` to build the project and run the unit tests, including the Flink operator and pipeline tests. The build targets Java 17 and runs independently of the local stack and AWS.

Run `docker compose run --rm verify` against a running stack for the startup check. See [monitoring](Monitoring.md) for SQL and alert examples, or [AWS deployment](Deployment-AWS.md) for the managed stack.
