# AWS EU-1 deployment

The [manual workflow](../.github/workflows/aws.yml) manages one demo in Ireland (`eu-west-1`). Pull requests and merges run CI only. **There is no shutdown timer.** The workflow timeout limits the runner, and AWS keeps running after the workflow ends.

## Deploy

1. Wait for CI on the merged `main` commit. Check the [account prerequisites](Cloud-Security.md#account-prerequisites), available credits and capacity for three Managed Flink applications. GitHub uses OIDC, so the laptop needs no AWS login.
2. As the repository owner, select **Actions → AWS EU-1 Deployment → Run workflow**. Choose `main`, leave **destroy** unchecked and use the defaults for a first run. Other branches are skipped. If `main` moves before checkout, dispatch the latest revision.
3. Docker builds three job JARs and one shared Lambda package. The workflow [checks the Lambda architecture and size](../scripts/check-lambda.py), opens the S3 backend and applies [the workload](../infra/aws). A new workload starts with empty data and state.
4. Check for four current JARs and `RUNNING` on `pv-eu1-raw`, `pv-eu1-agg` and `pv-eu1-gen`. Both readers start before the generator. In **Managed Service for Apache Flink**, check each application’s Flink dashboard for completed checkpoints and restarts.
5. In **API Gateway → APIs → pv-eu1-dashboard → Stages → `$default`**, open the invoke URL or append `/snapshot`. Allow a raw checkpoint, a minute boundary, grace and a monitor refresh. Check for advancing results and [compare raw and live counts](Monitoring.md#why-the-counts-differ).

## Inputs

| Input | Default | Meaning |
| --- | ---: | --- |
| `destroy` | false | Delete the workload and data. Skip the build and ignore traffic inputs. |
| `tps` | 1 | Original visits/s across all generator subtasks, 1–3,000 |
| `late_percent` | 0.1 | Share delayed with the original timestamp |
| `late_delay_minutes` | 2 | Whole minutes of delay, 1–30 |
| `duplicate_percent` | 0.1 | Share sent twice with the same ID and bytes |
| `grace_seconds` | 5 | Event-time disorder allowance, 0–3,600 whole seconds |

Percentages allow 0–100 with up to three decimal places. The expected delayed queue, including copies, is limited to 20,000 deliveries. Set the duplicate percentage separately for the requested load.

A provisioned shard supports up to [1,000 writes/s or 1 MB/s](https://docs.aws.amazon.com/streams/latest/dev/service-sizes-and-limits.html). Three shards at 3,000 original visits/s have no spare record capacity. Even with uniform UUIDs, short bursts can overload one shard. Check write throttling, incoming records, reader iterator age and failed checkpoints. A local Kafka load test cannot establish the sustainable AWS rate.

## Stop and restore one job

To demonstrate independence, stop `pv-eu1-agg` normally, wait for `READY` and check that new raw parts still appear. Run the application from its latest [snapshot](https://docs.aws.amazon.com/managed-flink/latest/java/how-snapshots.html). Check the backlog falls, checkpoints resume and alarms clear.

For a short pause, stop `pv-eu1-gen`, let both readers catch up, then stop both. Resume the readers before the generator. A quiet stream may leave its last window open. Kinesis retains records for 24 hours. The workload bucket aborts unfinished multipart uploads after seven days. For a long break, use **destroy**.

## Update or destroy

**Update** by dispatching the current `main` revision with **destroy** unchecked. Terraform uploads four JARs to `artifacts/<run>-<attempt>/`, switches consumers and removes the old keys. The workflow checks for exactly four nonempty current objects, without older versions or delete markers. Updates resume stopped applications and preserve output. Restore requires compatible Flink state.

**Finish the interview** by exporting any results you need, then run the same workflow from `main` with **destroy** checked. [The data bucket](../infra/modules/storage/main.tf) has `force_destroy = true`. This removes the archive, results, monitor files and JARs.

Verify the run succeeded. In Ireland, check that the three Flink apps, Kinesis stream, workload bucket, HTTP API, two Lambda functions, schedule, seven alarms, workload log groups and six workload roles are gone. If a run failed or was cancelled, check for an active deployment and the state lock, then rerun **destroy**. Keep the state for retries. A separate export or manually created resource is outside this stack.

## After destroy

**Leave the account setup in place.** The workflow owns the workload under `eu-west-1/terraform.tfstate`. The owner manages account resources separately under `foundation/terraform.tfstate`. Deleting the state bucket loses both histories and can block the next deployment.

| Outside workload destroy | What to keep and what it costs while idle |
| --- | --- |
| GitHub OIDC provider, `pageview-deploy-eu1` and its inline policy, `pageview-demo-run-boundary` | Keep for deployment. [IAM and STS](https://docs.aws.amazon.com/IAM/latest/UserGuide/introduction.html) have no standing fee. The same applies to AWS service-linked roles. Review trust if a repository changes hands. |
| `pageview-demo-alarms` and confirmed email subscription | Keep both. [Standard SNS](https://aws.amazon.com/sns/pricing/) charges for usage such as API requests and deliveries. An idle topic and address have no monthly fee. |
| Account budget and alert recipients | Keep them. [Budget tracking and notifications](https://aws.amazon.com/aws-cost-management/aws-budgets/pricing/) are free. Action-enabled budgets have separate pricing. |
| `pv-eu1-overview` | The account dashboard uses 42 metric rows and eight expressions. [CloudWatch](https://aws.amazon.com/cloudwatch/pricing/) includes three custom dashboards with up to 50 metrics each per month. Check account-wide usage and refresh the dashboard links if API Gateway gets a new URL. |
| AWS-managed `alias/aws/kinesis` key | Leave it alone. [KMS](https://aws.amazon.com/kms/pricing/) has no storage charge for AWS-managed keys. Requests may cost money. |
| GitHub environment, identifiers, branch protections and secrets | Keep for the next dispatch. These are GitHub settings and create no AWS runtime charges. |
| Private versioned state bucket, both state keys and lock history | Keep it. [S3 charges for every version](https://docs.aws.amazon.com/AmazonS3/latest/userguide/Versioning.html) and requests. The cost is small but can be nonzero. |

At [Ireland S3 Standard rates](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonS3/current/eu-west-1/index.json), the first storage tier is $0.023/GB-month. One 124 KB state version costs about $0.000003/month. Even 100 MB of retained versions is about $0.0023/month. PUT and LIST cost $0.005 per 1,000 requests and GET costs $0.0004 per 1,000. Check **Show versions** in the state bucket to include older copies. A lock’s current object is transient. Never remove an active lock manually.

The default [Flink application snapshots](https://docs.aws.amazon.com/managed-flink/latest/java/how-snapshots.html) go away with the application. Check separately for enhanced snapshots if you explicitly enabled that mode. Review Billing by service and region after usage has posted, especially after a failed destroy. Budget email can lag and does not stop resources.

## Spending

Approximate Ireland list prices in USD, checked 19 December 2026, before credits and variable usage.

| State | Main charges |
| --- | --- |
| Running | Three apps × (three worker KPUs + one orchestration KPU) × $0.12 = $1.44/hour. [Flink running storage](https://aws.amazon.com/managed-service-apache-flink/pricing/) adds about $0.069/hour at [Ireland rates](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonKinesisAnalytics/current/eu-west-1/index.json), using a 720-hour month. Three shards add $0.051/hour. Together about **$1.56/hour** before traffic and monitoring. |
| All apps stopped | The [three provisioned shards](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonKinesis/current/eu-west-1/index.json) alone cost **$36.72 per 30 days**. The monitor still runs every minute. Backups, S3, the public API, logs and alarms can also cost money. |
| Destroyed | Workload charges stop once deletion completes. The separate resources above remain. |

At 3,000 one-unit writes/s, [Kinesis PUT payloads](https://aws.amazon.com/kinesis/data-streams/pricing/) alone add about $0.18/hour before retries or duplicates. Storage grows with the archive. Recheck current prices and your budget before a longer run.
