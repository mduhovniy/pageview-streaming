# Deploy and test locally

Use Docker with Compose v2, around four CPUs and 8 GB of memory. Run from the repository root. The containers provide Java, Maven, Terraform and DuckDB. The local stack uses dummy credentials, an explicit LocalStack endpoint and local Terraform state. No AWS sign-in is needed.

## Start and verify

```bash
docker compose up --build -d --wait &&
docker compose run --rm -T admin status &&
docker compose run --rm -T verify
```

The first run builds and tests the JARs. Terraform creates the LocalStack bucket. Kafka creates `pageviews` with three partitions and `LogAppendTime`. The raw and aggregation jobs start first, followed by the generator. Look for three running jobs, each at parallelism three, and `RESULT: PASS`. The [probe](Monitoring.md#verify-end-to-end) normally takes around two minutes.

| Open | Check |
| --- | --- |
| [Flink](http://localhost:8081) | Nine slots, three jobs, successful checkpoints |
| [Counts dashboard](http://localhost:8082) | Raw and live visits, gap, latest minute and leading postcodes |
| [Grafana](http://localhost:3000) | Pipeline and Generator dashboards |
| [Prometheus](http://localhost:9090) | Scrape targets and counters |
| [Mailpit](http://localhost:8025) | Local alert mail |
| [LocalStack](http://localhost:4566/_localstack/health) | S3 health |

Host ports bind to loopback. Kafka stays inside the Compose network. Keep the demo off shared interfaces. Grafana allows anonymous viewing.

If a port is already allocated, find its owner before retrying. Changing the Compose project name alone leaves the host ports unchanged.

```bash
docker compose ls --all
docker ps --filter publish=4566 --format 'table {{.Names}}\t{{.Ports}}'
lsof -nP -iTCP:4566 -sTCP:LISTEN
```

Use the port from the first error. If another demo owns it, export its data before shutting it down from its own directory.

## Change the traffic

For a clean start at the local load target, run `TPS=3000 docker compose up --build -d --wait`. For a running stack, change generator settings by stopping it with a savepoint and resubmitting it.

```bash
docker compose run --rm admin stop gen
TPS=3000 docker compose run --rm admin submit gen
```

| Setting | Default | Effect |
| --- | ---: | --- |
| `TPS` | 1 | 1–3,000 original visits/s across the generator |
| `LATE_PERCENT` | 0.1 | Percentage held back with original event time |
| `LATE_DELAY_MINUTES` | 2 | 1–30 whole minutes in checkpointed state |
| `DUPLICATE_PERCENT` | 0.1 | Percentage repeated with the same ID and bytes |
| `SEED` | 1 | Repeat the visitor and postcode mix. IDs and timestamps are new. |
| `GRACE_SECONDS` | 5 | Aggregation’s event-time disorder allowance |

Percentages range from 0 to 100 with up to three decimal places. The generator limits expected delayed deliveries, including copies, to 20,000. Adjust duplicate traffic separately. Set delay and grace consistently for the generator, aggregation, watcher and verifier. The easiest way to change them together is to export the settings before starting a fresh stack.

At 3,000 visits/s expect about 180,000 visits per full minute, roughly 60,000 per partition. Check the actual rate, completed checkpoints and lag in [Grafana](http://localhost:3000). To test rollover, start before a UTC hour change, keep running through the delay and at least one more raw checkpoint, and inspect **both** event hours. Later deliveries add parts to the older prefix.

## Inspect the local S3 objects

Flink uses `flink-s3-fs-hadoop` with `s3a://pageview-streaming-local/` and path-style access. The archive publishes Zstd Parquet parts on raw checkpoints, normally every 60 seconds per active hour and partition. The aggregation publishes a sorted NDJSON part on the first successful checkpoint after each populated minute closes. Ignore temporary objects.

With the AWS CLI installed, use a subshell and a new destination for each export. The explicit endpoint keeps requests on the laptop.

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

Use the [DuckDB query](Monitoring.md#recount-downloaded-files) in the printed directory. An export while jobs run can span different checkpoints. Allow for [provisional counts](Monitoring.md#why-the-counts-differ).

## Stop and restore a consumer

Save and stop aggregation while the other jobs continue. After a minute, check for another raw part and resubmit aggregation.

```bash
docker compose run --rm admin stop agg
sleep 75
docker compose run --rm admin submit agg
docker compose run --rm admin status
```

Check the other job IDs stayed the same, the backlog clears and each populated minute has one result. A missing-job alert during the stop is expected.

[Admin commands](../docker/flink-admin.sh) take `raw`, `agg` or `gen`. Use `savepoint` to save without stopping. Use `stop` then `submit` for a normal restart. `cancel` leaves retained checkpoints. `submit` searches saved state before starting fresh. **`fresh` discards the job’s saved state**, which can lose an open minute or recently seen IDs.

## Stop or reset

**Export first.** `docker compose down` removes LocalStack and its data, including open multipart uploads. Kafka, Flink state and local Terraform volumes remain. A later start can fail if retained checkpoints refer to missing uploads. Keep LocalStack running for recovery demonstrations.

For a deliberate clean reset, `docker compose down -v` also removes the project’s named volumes, including Kafka, checkpoints, savepoints and the Maven cache.

## Run CI locally

```bash
docker compose run --rm --no-deps -T it
docker compose run --rm --no-deps -T rules
```

The [CI workflow](../.github/workflows/ci.yml) runs Maven verification in a pinned container targeting Java 17. It then checks Prometheus configuration and replays the [alert tests](../pageview-monitoring/grafana/alerting/rules-test.yaml) with promtool. These commands need neither a running stack nor an AWS account.
