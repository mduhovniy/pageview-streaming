# Pageview streaming

Three single-slot Flink jobs generate visits, archive the original JSON and publish live counts by UK postcode for each UTC minute. DuckDB recounts the archive to show how many visits arrived after the live window closed.

```json
{"user_id":1234,"postcode":"EH4 3YE","webpage":"www.website.com/index.html","timestamp":1611662684}
```

The generator uses 269 synthetic, two-part postcodes. Each district has a stable inward code so a replay produces the same bytes and the charts have a consistent set of labels.

## Run locally

Give Docker about four CPUs and 8 GB of memory. Paste the block into a terminal at the repository root. The commands stop at the first error.

```bash
docker compose up --build -d --wait &&
docker compose run --rm -T admin status &&
docker compose run --rm -T verify
```

Expect three running jobs. On a fresh start, `verify` reports **5 raw visits, 4 live visits and 1 late visit**. Regular traffic continues automatically. Open [DuckDB](http://localhost:8082), [Flink](http://localhost:8081) or [Grafana](http://localhost:3000). Select **Last 10 minutes** in Grafana when comparing rankings.

Export any local objects you need before `docker compose down`. The [local guide](docs/Local-Deployment.md) covers port conflicts, traffic settings and recovery.

## Run in AWS EU-1

**Merging a pull request runs CI only.** After CI passes on `main`, follow the [first deployment guide](docs/AWS-Deployment.md) and open [AWS EU-1 Deployment](https://github.com/mduhovniy/pageview-streaming/actions/workflows/aws.yml). Choose `main` and leave **destroy** unchecked. The run summary links to the public dashboard and its JSON snapshot.

One Terraform apply deploys the three Managed Flink applications, one Kinesis shard, private S3 storage and monitoring in `eu-west-1`. Each redeployment replaces the four JARs and checks that only the current release remains. Local runs use Kafka and LocalStack. Both start at one visit per second, 0.1% delayed by two minutes, 0.1% exact duplicates and five seconds of grace.

**There is no shutdown timer.** Stop all three applications between sessions to lower costs. Kinesis, monitoring and storage still incur charges. Run the workflow again with **destroy** checked to remove the workload and its data. Terraform state stays in a separate private S3 bucket.

## GitHub Actions

| Workflow | Trigger | Purpose |
| --- | --- | --- |
| CI | Pull request or push to `main` | Build and test in Docker with Kafka Testcontainers and Flink MiniCluster |
| AWS EU-1 Deployment | Owner dispatch on `main` | Deploy or destroy the single stack |
| Dependabot Updates | Weekly | Propose grouped dependency updates for review |

See [architecture](docs/Pageviews-Architecture.md) for event identity, [monitoring](docs/Monitoring.md) for counts and alerts, and [cloud security](docs/Cloud-Security.md) for access and state protection.
