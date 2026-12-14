# Pageview streaming

Three single-slot Flink jobs generate visits, archive their original JSON and count pageviews by UK postcode district in UTC minutes. DuckDB recounts the archive so you can see which visits arrived too late for the published counts.

```json
{"user_id":1234,"postcode":"SW19","webpage":"www.website.com/index.html","timestamp":1611662684}
```

## Run locally

Give Docker about four CPUs and 8 GB of memory. From the repository root run

```bash
docker compose up --build -d --wait
docker compose run --rm admin status
docker compose run --rm verify
```

On a fresh start the generator sends a duplicate and a late visit. Expect **five archived visits, four live visits and one late visit**. Continuous traffic follows automatically. Open the [DuckDB dashboard](http://localhost:8082), [Flink](http://localhost:8081) or [Grafana](http://localhost:3000). Use the same ten-minute interval for comparisons.

Run `docker compose down` to stop. Export any local objects you need first. See [local deployment](docs/Local-Deployment.md) for traffic controls, recovery and reset.

## GitHub Actions

| Workflow | Trigger | Result |
| --- | --- | --- |
| CI | Pull request or push to `main` | Docker runs Maven verify with Kafka Testcontainers and Flink MiniCluster. |
| AWS EU-1 Deployment | Manual, from `main` | Build and apply one stack, or select **destroy** to remove it. |
| Dependabot Updates | Weekly | Propose grouped dependency updates for review. |

**Merging a PR never deploys to AWS.** [AWS deployment](docs/AWS-Deployment.md) uses a single Kinesis shard in `eu-west-1` instead of the local Kafka partition. The cloud stack keeps running and billing until you destroy it. Stopping the generator only pauses traffic.

Both environments default to one visit per second, 0.1% delayed by two minutes, 0.1% exact duplicates and five seconds of aggregation grace.

See [architecture](docs/pageviews-architecture.md) for event identity and recovery, [monitoring](docs/Monitoring.md) for SQL and alerts, and [cloud security](docs/Cloud-Security.md) for access and state protection.
