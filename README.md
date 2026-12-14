# Pageview streaming

Three Flink jobs generate visits, archive the original events and count pageviews by postcode in one-minute UTC windows. DuckDB independently recounts the archive so you can see which visits missed the live cutoff.

```json
{"user_id":1234,"postcode":"SW19","webpage":"www.website.com/index.html","timestamp":1611662684}
```

## Run locally

Allow about four CPUs and 8 GB of memory for Docker. From the repository root, run these commands in order.

```bash
docker compose up --build -d --wait
docker compose run --rm admin status
docker compose run --rm fixture
docker compose run --rm verify
```

Check that all three jobs are running before starting the fixture. It stops the generator with a savepoint, sends six deliveries in a separate minute and resumes from the savepoint. Expect **five raw visits and four live visits**. One duplicate drops out of both totals. One SW19 visit arrives late and appears only in raw. The live result is EC2 = 1 and SW19 = 3.

Open the [DuckDB dashboard](http://localhost:8082) for totals, the gap and the leading postcodes. It refreshes every 15 seconds. Select **Last 10 minutes** in [Grafana](http://localhost:3000) to compare the default lookback. Check [Flink](http://localhost:8081) for job health, [Prometheus](http://localhost:9090) for metrics and [Mailpit](http://localhost:8025) for local alerts. Stop the stack with `docker compose down`. Export any LocalStack objects you need first.

## What runs where

| Component | Local | AWS EU-1 (`eu-west-1`) |
| --- | --- | --- |
| Compute | Three jobs on a three-slot session cluster | Three Managed Flink applications with one processing slot each |
| Stream | One Kafka partition | One provisioned Kinesis shard |
| Storage | LocalStack S3 | Private S3 with separate state, artifact and data buckets |
| Monitoring | DuckDB watcher, loopback dashboard, Grafana and Mailpit | DuckDB on Lambda, read-only HTTPS dashboard, CloudWatch and SNS |
| Lifetime | Until stopped | Immediate teardown after verification or 1–60 minutes after readiness, default 30 |

`STREAM_BACKEND` selects the connector for all three jobs. Default traffic is one visit per second, with 0.1% delayed by two minutes and 0.1% resent as exact duplicates. The event timestamp selects the minute. Stream arrival must precede minute end plus the configured grace period, five seconds by default. Both consumers suppress repeated `event_id` values for one hour. Identical payloads with different IDs count separately.

## Releases and CI

Pull requests and pushes to `main` run tests, build the images, validate Terraform and scan for secrets. Weekly dependency updates are grouped by ecosystem for review. Merged branches are deleted by GitHub.

After [foundation setup](docs/AWS-Foundation.md), a successful `main` build for a merged PR can start the **full AWS stack with immediate teardown**. The release must match the merged files and the approved digest. Direct pushes, open PRs and repeated runs cannot start a deployment. For a timed session use **Actions → EU-1 demo**. AWS owns the timer and cleanup.

**EU-1** is the project label for AWS region `eu-west-1`. The durable foundation is in place. Every changed Git tree, including a dependency update, needs its own verified bundle before a merge can start a demo. Allow about **$0.32 per immediate run** at the [assumed rollout and cleanup times](docs/AWS-Costs.md), plus shared foundation charges. A $90 budget alert can lag behind actual spend.

## Guides

| Goal | Guide |
| --- | --- |
| Configure traffic, recover a job or reset the laptop stack | [Local deployment](docs/Local-Deployment.md) |
| Compare counts, SQL, dashboards and alerts | [Monitoring and DuckDB](docs/Monitoring.md) |
| Understand delivery, late data and checkpoints | [Architecture](docs/pageviews-architecture.md) |
| Set up protected access and publish a release | [AWS foundation](docs/AWS-Foundation.md) |
| Run a demo, practise recovery and verify cleanup | [AWS deployment](docs/AWS-Deployment.md) |
| Review permissions, public exposure and state | [Cloud security](docs/Cloud-Security.md) |
| Estimate costs and compare alternatives | [EU-1 costs and timings](docs/AWS-Costs.md) |
| Check delivery status and outstanding rollout tests | [Implementation plan](docs/Pageviews-Implementation-Plan.md) |
