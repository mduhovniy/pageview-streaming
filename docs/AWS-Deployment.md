# AWS EU-1 deployment

There is one stack in the personal account in `eu-west-1`. Every deployment updates it in place from `main`. Pull requests and merges only run CI.

**There is no automatic shutdown.** Stopping the generator leaves the consumers, stream, monitoring and public endpoint running. Select **destroy** when you finish, including after a partial or failed deployment.

## Deploy

1. Confirm [GitHub access and state protection](Cloud-Security.md), Managed Flink access and enough credit. Wait for CI on `main` to pass.
2. Open **Actions → AWS EU-1 Deployment → Run workflow**. Choose `main` and leave **destroy** unchecked. Set traffic values if needed.
3. The runner fetches the current commit, builds the three Flink JARs and the shared Lambda package in Docker, then runs one Terraform apply from `infra/aws`. A stale dispatch fails before deployment. Dispatch again from the latest `main`.
4. Terraform creates a single provisioned Kinesis shard, private S3 storage, two readers, monitoring and the public dashboard before starting `pv-eu1-gen`. The workflow also resumes applications stopped in the console, checking the readers before the generator.
5. Open the dashboard URL in the run summary. On a fresh stream expect **5 raw and 4 live** in the startup check, followed by continuous traffic. Allow time for checkpoints, the UTC minute boundary, aggregation grace and the next refresh. A restored generator continues its saved sequence. It does not repeat a completed startup check.

A completed workflow leaves the stack running. Check the [dashboard and alarms](Monitoring.md) to verify that counts advance. For each job open **Managed Service for Apache Flink → Streaming applications → application → Apache Flink dashboard** in EU-1.

## Inputs

| Input | Default | Meaning |
| --- | ---: | --- |
| `destroy` | false | Remove the workload and all its data. All five traffic fields are ignored. |
| `tps` | 1 | Whole visits per second, 1–50, before duplicates |
| `late_percent` | 0.1 | Percentage of original visits to hold back |
| `late_delay_minutes` | 2 | Whole minutes to hold a delayed visit, 1–30 |
| `duplicate_percent` | 0.1 | Percentage to send twice with identical ID and bytes |
| `grace_seconds` | 5 | Seconds after a UTC minute ends before the aggregation closes it, 0–3600 |

Percentages range from 0 to 100 with up to three decimal places. The expected number of queued deliveries, including duplicates, must stay at or below 20,000.

## Stop and restore one job

Choose **Stop** on `pv-eu1-gen` to pause traffic. For a recovery drill, stop `pv-eu1-agg` instead and watch the archive advance. Use a normal stop so Flink can take a [snapshot](https://docs.aws.amazon.com/managed-flink/latest/java/how-snapshots.html). Wait for `READY`, then choose **Run** and restore the latest snapshot. Confirm that checkpoints advance and the dashboard recovers. The stream retains 24 hours of records.

## Update or destroy

Run the same workflow with **destroy** unchecked to deploy new code or settings. Each deployment gets fresh object keys. Terraform replaces the four packages and deletes the old objects permanently. Data and job names stay in place. A failed update can leave both generations until the next successful apply or destroy.

For cleanup, run it from `main` with **destroy** checked. This skips the build, traffic settings and startup. Terraform removes the workload including the public API, alarms, roles, logs, Lambdas, applications, stream, binaries and archived data. Export any data you need first. The private state bucket and its history remain.

Wait for a successful destroy. If interrupted, check that no deployment is active and dispatch **destroy** again. Verify that the `pv-eu1-` applications, stream, functions, API and workload bucket are gone. Keep the state file intact for retries. The workflow timeout limits the runner only.

## Spending

At the [EU-1 Flink rates](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonKinesisAnalytics/current/eu-west-1/index.json), three running applications use six [billable KPUs](https://aws.amazon.com/managed-service-apache-flink/pricing/) at $0.12 per KPU-hour, plus 150 GB of running storage at $0.11 per GB-month. With one [Kinesis shard](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonKinesis/current/eu-west-1/index.json) at $0.017 per shard-hour, that is **about $0.76 per running hour or $18.24 per day** using a 720-hour month. Allow extra for startup, cleanup, snapshots, requests, monitoring and data transfer. These estimates are before credits.

Check Billing for remaining credits. The $90 email alert can [arrive after charges accrue](https://docs.aws.amazon.com/cost-management/latest/userguide/budgets-managing-costs.html). It cannot stop the stack or enforce a spending limit.
