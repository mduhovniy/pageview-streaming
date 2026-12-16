# Pageview streaming

Three Flink jobs generate visits, archive the original JSON and count pageviews by postcode every minute. At 100,000 visits a day the average is about 1.16 visits per second. One Kafka partition or Kinesis shard is enough for this demo.

```json
{"user_id":1234,"postcode":"EH4 3YE","webpage":"www.website.com/index.html","timestamp":1611662684}
```

## Run locally

Give Docker about four CPUs and 8 GB of memory. From the repository root, run the following commands.

```bash
docker compose up --build -d --wait &&
docker compose run --rm -T admin status &&
docker compose run --rm -T verify
```

Expect three running jobs and `RESULT: PASS`. A fresh generator sends six deliveries. One is a duplicate, so the archive keeps **five visits**. One arrives late, so the live count is **four**. Regular traffic starts automatically.

Open the [DuckDB dashboard](http://localhost:8082) to compare counts, [Flink](http://localhost:8081) to see the jobs or [Grafana](http://localhost:3000) for metrics. Select **Last 10 minutes** in Grafana to compare rankings.

Stop with `docker compose down`. **Export any objects you need first.** LocalStack loses them when its container is removed. The [local guide](docs/Deployment-Local.md) covers exports, port conflicts, traffic settings and recovery.

## Follow one visit

A visit at 10:04:58 UTC belongs to the 10:04 minute. With five seconds of grace, a delivery at 10:05:03 counts. A delivery at 10:05:05 goes only to the archive.

| Start here | What happens |
| --- | --- |
| [GeneratorJob](pageview-generator-stream/src/main/java/io/pageview/generator/stream/GeneratorJob.java) | Sends one visit per second by default. The event ID travels outside the JSON. |
| [PageviewSource](pageview-common/src/main/java/io/pageview/common/flink/PageviewSource.java) | Each reader follows the stream independently and drops retries of the same ID for one hour. |
| [RawPageviewJob](pageview-raw-stream/src/main/java/io/pageview/raw/RawPageviewJob.java) | Keeps the original bytes in one file per arrival hour under `raw/`. |
| [PostcodeAggregationJob](pageview-postcode-agg-stream/src/main/java/io/pageview/agg/PostcodeAggregationJob.java) | Publishes one sorted file per populated event minute under `agg/`. |
| [DuckChecks](pageview-monitoring/src/main/java/io/pageview/monitoring/DuckChecks.java) | Recounts the archive by event minute so you can see what arrived too late. |

See the [architecture diagram and output examples](docs/Architecture.md) or [monitoring guide](docs/Monitoring.md) for the details.

## Run in AWS EU-1

Local runs use Kafka and LocalStack. The [AWS deployment](docs/Deployment-AWS.md) uses the same jobs with Kinesis, Managed Flink and S3 in `eu-west-1`. Review [cloud access and state protection](docs/Cloud-Security.md) first.

Pull requests and merges run CI only. After CI passes on `main`, the repository owner can select **Actions → AWS EU-1 Deployment → Run workflow**. Choose `main` and leave **destroy** unchecked. GitHub always shows the branch selector, but runs from other branches are skipped. Find the [dashboard](docs/Monitoring.md#shared-dashboard-in-aws) in the AWS console.

**There is no shutdown timer.** Stop all three applications between sessions to lower costs. Kinesis, monitoring and storage still incur charges. Run the workflow with **destroy** checked to remove the workload and its data. Terraform state stays in a separate private S3 bucket.
