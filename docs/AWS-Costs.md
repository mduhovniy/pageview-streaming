# AWS cost estimate for the managed demo

**Ireland (`eu-west-1`) · USD · 13 December 2026 · planning only**

The [chosen stack](AWS-Deployment.md) uses one Kinesis shard, three Managed Flink applications and DuckDB on Lambda.
Budget about **$0.69 per 30-minute live run** or **$1.13 per 60-minute live run**, plus about **$0.12 a month** for the foundation under the storage assumption below. Ten default runs in one month come to **$7.01**. Thirty one-hour runs come to **$34.16** at typical timings or **$57.78** in the slow scenario. Actual costs depend on successful cleanup, billing rounding, request volume and traffic.

## Account and credits

**Managed Flink requires the Paid plan.** The [AWS Free Tier catalog](https://aws.amazon.com/free/)
lists [Managed Service for Apache Flink](https://aws.amazon.com/api/dirs/items/search?item.directoryId=acquisition-cards-interactive-free-tier-products-v2&item.locale=en_US&item.name=amazon-managed-service-for-apache-flink)
and [MSK](https://aws.amazon.com/api/dirs/items/search?item.directoryId=acquisition-cards-interactive-free-tier-products-v2&item.locale=en_US&item.name=amazon-managed-streaming-for-apache-kafka)
as Paid plan exclusive. The owner upgraded this account and the Ireland Flink API responded during the read-only review. The deployment never changes the plan. Verify credits, service access and quotas before enabling starts.

On a [Paid plan](https://aws.amazon.com/free/free-tier-faqs/), remaining unexpired credits can cover eligible
charges. Check the actual expiration date and applicable services in Billing before each run.
[AWS credit terms](https://aws.amazon.com/awscredits/) exclude taxes and certain charges. Other account
usage also draws on the balance. Keep the original **$100 planning limit** and the **$90 pre-credit
budget**. [Budget alerts can lag](https://docs.aws.amazon.com/cost-management/latest/userguide/budgets-managing-costs.html).

## Live time and total billable time

The timer starts once the full pipeline and dashboard pass readiness checks. The generator runs until cleanup starts. With `teardown=true`, skip the live wait. Each scenario includes two short build jobs. The controller waits without keeping a worker running.

| Scenario | Rollout | Live | Cleanup | Total used for pricing | Build minutes |
| --- | ---: | ---: | ---: | ---: | ---: |
| Merged PR or manual immediate teardown | 10 min | 0 min | 5 min | 15 min | 15 |
| Default | 10 min | 30 min | 5 min | 45 min | 15 |
| Maximum | 10 min | 60 min | 5 min | 75 min | 15 |
| Slow default | 40 min | 30 min | 20 min | 90 min | 60 |
| Slow maximum | 40 min | 60 min | 20 min | 120 min | 60 |

These are planning assumptions, pending measurements of the first full deployment. Charge for the full capacity throughout rollout and cleanup. Billing continues until resources actually disappear.

## Automatic runs after merge

Ordinary PR checks run on GitHub without AWS credentials. After setup, a merged PR can start the full stack once. With immediate teardown, ten minutes of rollout and five minutes of cleanup, the model below gives **$0.318 per run** or **$3.30 for ten** with one month of foundation charges. At 40 minutes of rollout and 20 minutes of cleanup, allow **$1.105 per run** or **$11.17 for ten**. Add these runs to timed sessions and count the foundation once. Dependency updates can also qualify when merged and approved. Check the actual receipts and billed durations after the first run.

## Estimated credit draw in USD

Assume eligible charges, a single billing month, one viewer and one month of private state storage. The table uses list prices before allowances, taxes and unrelated account activity.

| Cycles | 30 min live | 60 min live | 30 min live, slow | 60 min live, slow |
| ---: | ---: | ---: | ---: | ---: |
| 1 | $0.81 | $1.26 | $1.62 | $2.04 |
| 5 | $3.57 | $5.80 | $7.59 | $9.73 |
| 10 | **$7.01** | **$11.47** | **$15.06** | **$19.34** |
| 20 | $13.90 | $22.81 | $29.99 | $38.56 |
| 30 | $20.79 | $34.16 | $44.93 | $57.78 |

Thirty maximum-length runs leave about **$65.84** of the $100 allowance at normal timings or **$42.22** in the slow case. The latter leaves **$32.22** before the $90 alert threshold, prior to other spending. Check actual billing between runs. The controller reserves $5 under the budget and requires at least $10 of reported credits. Neither check guarantees a spending cap.

Unused [CodeBuild](https://aws.amazon.com/codebuild/pricing/), [Lambda](https://aws.amazon.com/lambda/pricing/) and [Step Functions](https://aws.amazon.com/step-functions/pricing/) allowances may reduce the bill. The model counts only posted eligible credits. The optional Lambda web-app activity calls for a Function URL. This design uses API Gateway. Do not assume an additional reward or enable a second public route to obtain one.

## Audit the estimate

Each application has parallelism 1, one parallel task per KPU and autoscaling off.
[AWS allocates one processing KPU](https://docs.aws.amazon.com/managed-flink/latest/java/how-scaling.html)
per application at these settings. [Flink pricing](https://aws.amazon.com/managed-service-apache-flink/pricing/)
adds one orchestration KPU per streaming application and meters compute by the second. The
[minimum per running application](https://aws.amazon.com/managed-service-apache-flink/faqs/) is two KPUs
and 50 GB of running storage. Three single-slot applications therefore cost **six KPUs plus 150 GB**,
even at one visit per second.

The linked AWS Price List files give the regional rates. The model uses 720 hours per month for
proration, rounds each [on-demand build](https://aws.amazon.com/codebuild/pricing/) up to whole minutes
and budgets a full shard-hour for each started hour. Source prices can change. Recheck them before deployment.

| Item and Ireland price source | Normal-cycle calculation | USD |
| --- | --- | ---: |
| [Managed Flink compute](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonKinesisAnalytics/current/eu-west-1/index.json) | 6 KPUs × $0.12 × 0.75 h | 0.54000 |
| [Flink running storage](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonKinesisAnalytics/current/eu-west-1/index.json) | 150 GB × $0.11 per GB-month × 0.75/720 | 0.01719 |
| [Kinesis Data Streams](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonKinesis/current/eu-west-1/index.json) | 1 provisioned shard-hour × $0.017 + 6,000 PUT units × $0.0165 per million | 0.01710 |
| [CodeBuild](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/CodeBuild/current/eu-west-1/index.json) | 10 + 5 Linux ARM `general1.small` minutes × $0.00385/min | 0.05775 |
| [Step Functions Standard](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonStates/current/eu-west-1/index.json) | 50 transitions including checks and wait × $0.000025. The wait has no duration charge. | 0.00125 |
| [S3 Standard](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonS3/current/eu-west-1/index.json) | 1 GB for 1 h at $0.023/GB-month, 1,000 write/list requests at $0.005/1,000 and 10,000 reads at $0.0004/1,000 | 0.00903 |
| [DuckDB on Lambda](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AWSLambda/current/eu-west-1/index.json) | 270 calls × 1 GB × 2 s at $0.0000166667/GB-s, plus $0.20/million requests | 0.00905 |
| [HTTP API](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonApiGateway/current/eu-west-1/index.json), serving Lambda and [internet transfer](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AWSDataTransfer/current/eu-west-1/index.json) | 150 GETs at $1.11/million, 150 Lambda calls at 128 MB for 0.25 s each, 0.01 GB out at $0.09/GB | 0.00117 |
| [CloudWatch](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonCloudWatch/current/eu-west-1/index.json) | 9 custom metrics at $0.30 and 7 standard alarm metrics at $0.10 per month, each for 2 clock hours. Add 1,500 billable requests or metric reads at $0.01/1,000, 0.02 GB logs at $0.57/GB and one day at $0.03/GB-month. | 0.03587 |
| [KMS](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/awskms/current/eu-west-1/index.json), [Scheduler](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AWSEvents/current/eu-west-1/index.json) and [SNS](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonSNS/current/eu-west-1/index.json) | 100 symmetric requests at $0.03/10,000, 50 scheduled invocations at $1/million including the cleanup guard, 10 publishes at $0.50/million and 10 email deliveries at $2/100,000 | 0.00056 |
| **Per cycle, excluding monthly foundation charges** | **Unrounded inputs, before allowances** | **0.68897** |

Add **$0.123 once per month** for one durable failure alarm at $0.10 and 1 GB of retained S3 Standard objects at $0.023. This includes a modest allowance for releases, state and old versions. The actual footprint grows with each retained release. Keep the exact bundle for every live run. S3 requests are in the cycle estimate. For another scenario let `h` be the total hours, `b` the build minutes and `n` the total minutes divided by 45, rounded up. Scale the small usage items by whole blocks to allow for retries and additional viewers. Charge shard time separately.

```text
cycle USD = (6 × 0.12 + 150 × 0.11 / 720) × h
          + 0.017 × ceil(h) + 0.00385 × b
          + (0.000099 + 0.0569300321) × n
total USD = cycles × cycle USD + 0.123
```

For 75 minutes, `h = 1.25`, `b = 15` and `n = 2`. That gives $1.13445 per cycle before the monthly foundation charge. For 120 minutes, `h = 2`, `b = 60` and `n = 3`. Use unrounded values for the totals.

## Assumptions that change the result

- **Throughput.** At 1 TPS the live window contains 1,800 or 3,600 logical visits. The PUT budget allows for
  readiness probes, heartbeats and retries. Use two polling readers, default retention and
  [25 KB PUT units](https://aws.amazon.com/kinesis/data-streams/pricing/). Enhanced fan-out and
  extended retention are excluded.
- **Monitoring.** Allow four raw snapshots, one aggregate and one health tick per minute for 45 minutes.
  Count five CloudWatch reads per monitor invocation plus checkpoint queries. Longer grace and delay increase S3 reads and query time. Assume one viewer polling every 15 seconds for 30 minutes plus page loads. More viewers, retries,
  detailed logs or high-cardinality [CloudWatch dimensions](https://aws.amazon.com/cloudwatch/pricing/)
  can raise the bill. Each additional standard custom metric at the modeled rate adds about $0.00083 for two billed hours. Recount metric series after the first deployment. Exclude NAT gateways, dedicated endpoints, public IPv4 addresses, paid domains,
  provisioned Lambda concurrency, customer-managed keys and GitHub Actions charges.
- **Cleanup.** Verify the three applications and stream are gone. Check for retained
  [enhanced snapshots](https://docs.aws.amazon.com/managed-flink/latest/java/how-snapshots.html)
  separately. The model assumes no retained backups. At $0.023 per GB-month they continue to cost
  money after the application is deleted. A further 24 hours of the three applications, storage
  and one shard alone would add about **$18.24**. A second five-minute destroy job adds about $0.019.
- **Recovery drill.** Keep the timer fixed. A short stop may reduce running compute. Allow for snapshot storage, extra checks, retries and email. Any extra control builds add $0.00385 per billed minute. A long-lived alert subscription, larger release storage, frequent health queries or abandoned resources can change these numbers.

## Alternatives considered

Compare a 30-minute live session with five minutes for teardown. Rollout estimates include readiness checks. They are estimates for this workload, with no AWS timing guarantee. Use the same 45-minute billing blocks and monthly foundation charge for each stack. Adjust the main service and build durations. The lower-cost standalone alternative has less isolation.

| Stack | Rollout estimate | Total | One cycle | Ten cycles |
| --- | ---: | ---: | ---: | ---: |
| Kinesis, Managed Flink, DuckDB | 10 min | 45 min | $0.81 | $7.01 |
| Smallest provisioned MSK, Managed Flink, DuckDB | 25 min | 60 min | $1.20 | $10.85 |
| Kinesis, standalone Flink on one Fargate task, DuckDB | 8 min | 43 min | $0.33 | $2.24 |
| Kinesis, Managed Flink, Athena | 10 min | 45 min | $0.82 | $7.06 |

- **Stream.** A single provisioned shard fits the demo and avoids broker networking. For [provisioned MSK](https://docs.aws.amazon.com/msk/latest/developerguide/broker-instance-sizes.html) model two `kafka.t3.small` brokers across two zones and one partition, with [1 GiB per broker](https://docs.aws.amazon.com/msk/latest/developerguide/limits.html). [Ireland prices](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonMSK/current/eu-west-1/index.json) are $0.0499 per broker-hour and $0.11 per GB-month. With equal 45-minute timing, ten runs would cost about $7.59. Extra startup time drives most of the difference. VPC connectivity, extra storage and topic setup can add cost.
- **Compute.** The [Fargate estimate](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonECS/current/eu-west-1/index.json) packs all jobs into 2 vCPU at $0.04048 each and 8 GiB at $0.004445 each per hour plus [one public IPv4 address](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonVPC/current/eu-west-1/index.json) at $0.005/hour. Allow another $0.10 per month prorated for a small private image. This would require building and operating the session cluster, securing the UI and managing recovery. The three managed applications provide independent lifecycles and AWS console access.
- **Analytics.** [Athena](https://aws.amazon.com/athena/pricing/) at [the Ireland rate](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonAthena/current/eu-west-1/index.json) of $5/TB with a 10 MB query minimum costs about $0.0135 for 270 combined queries at the minimum, before result storage. Replace the $0.00905 DuckDB line. Larger scans cost more. DuckDB reuses local SQL and keeps the dashboard independent of query startup time. Benchmark cold starts and scan sizes before increasing TPS.
