# Pageview streaming

Three Apache Flink jobs generate pageviews, archive the original JSON and count visits per postcode per UTC minute. Run them with Kafka and LocalStack on a laptop or with Kinesis, Managed Flink and S3 in Ireland.

The stream value has four fields. Its key is a separate UUID called `event_id`.

```json
{"user_id":1234,"postcode":"EH4 3YE","webpage":"www.website.com/index.html","timestamp":1611662684}
```

## Run locally

Start Docker with roughly four CPUs and 8 GB of memory. From this directory run

```bash
docker compose up --build -d --wait &&
docker compose run --rm -T admin status &&
docker compose run --rm -T verify
```

Look for three running jobs and **`RESULT: PASS`**. The probe sends four visits and a retry, waits for the window to close, then sends a fifth visit for that minute. The archive should hold five original payloads exactly once. The live count stays at four.

Open the [counts dashboard](http://localhost:8082), [Flink](http://localhost:8081) or [Grafana](http://localhost:3000). For a higher rate, see [traffic settings](docs/Deployment-Local.md#change-the-traffic). Export any files you want to keep before `docker compose down` removes LocalStack. See [shutdown and reset](docs/Deployment-Local.md#stop-or-reset).

## Follow one visit

| Stage | Design |
| --- | --- |
| [Generator](pageview-generator-stream/src/main/java/io/pageview/generator/stream/GeneratorJob.java) | Flink DataGen starts at one visit/s. A retry reuses the event ID and bytes. |
| [Independent readers](pageview-common/src/main/java/io/pageview/common/flink/PageviewSource.java) | Both use `keyBy(event_id)` and ten minutes of first-seen state. |
| [Archive](pageview-raw-stream/src/main/java/io/pageview/raw/RawPageviewJob.java) | No watermarks. A Flink FileSink writes Zstd Parquet parts per event hour and source partition. |
| [Live counts](pageview-postcode-agg-stream/src/main/java/io/pageview/agg/PostcodeAggregationJob.java) | Event-time windows reduce by full postcode and an event-ID bucket. One final merge writes sorted NDJSON. |
| [Recount](pageview-monitoring/src/main/java/io/pageview/monitoring/DuckChecks.java) | DuckDB reads new parts and compares archived and published counts. |

Both environments default to three partitions or shards and parallelism three. **3,000 visits/s is a local test target and the nominal three-shard write ceiling.** Uneven key distribution, record sizes and duplicate traffic affect Kinesis capacity. See [architecture](docs/Architecture.md) and [monitoring](docs/Monitoring.md).

## Run in AWS EU-1

Pull requests and merges run CI only. After merging, the owner can dispatch [AWS EU-1 Deployment](.github/workflows/aws.yml) from `main`. Check [account access](docs/Cloud-Security.md) and follow the [AWS guide](docs/Deployment-AWS.md).

**There is no shutdown timer.** After the demo, export any results and run the workflow with **destroy** checked. Keep the separate account setup for the next run. The [cleanup and cost checklist](docs/Deployment-AWS.md#after-destroy) explains what remains.
