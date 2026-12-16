# AWS EU-1 deployment

The repository owner starts [AWS EU-1 Deployment](../.github/workflows/aws.yml) from `main` in `eu-west-1`. Only `main` can deploy. GitHub always shows the **Use workflow from** branch selector for manual runs, but a run from any other branch is skipped. The workflow manages a single Terraform workload using a persistent S3 state key. Pull requests and merges run CI only.

| Goal | Action | What remains |
| --- | --- | --- |
| Start or update | Run the workflow with **destroy** unchecked | Three running applications, stream, storage and monitoring |
| Pause between sessions | Stop all three applications in the Flink console | Stream, stored data, snapshots, dashboard and alarms |
| Resume unchanged code | Start the readers, then the generator in the console | The same deployment and S3 objects |
| Finish | Run the workflow with **destroy** checked | Persistent state and [account access controls](Cloud-Security.md#account-prerequisites) |

**Nothing shuts down automatically.** The workflow timeout only limits the GitHub runner. Stopping the generator pauses new traffic, but the two running readers still incur Flink charges.

## Deploy

1. Wait for CI on the merged `main` commit. Confirm the [environment and account prerequisites](Cloud-Security.md#account-prerequisites), remaining credits and regional access to three Managed Flink applications. GitHub authenticates with OIDC. You can close the laptop once the run starts.
2. In **Actions → AWS EU-1 Deployment → Run workflow**, keep `main` in **Use workflow from**, leave **destroy** unchecked and keep the [defaults](#inputs) for the first run. Choose **Run workflow**. If `main` changed before the fetch, dispatch a new run for its current revision.
3. Follow the job log. Docker builds three job JARs and one shared Lambda package. A size and architecture check runs before AWS sign-in. Terraform opens the private S3 state, then applies [the entire stack](../infra/aws).
4. On first creation, the single Kinesis shard and storage precede the applications. The raw and aggregation readers start before the generator. The generator also waits for the monitoring resources. The workflow checks the four S3 packages, resumes any stopped applications in reader-first order and checks all three are `RUNNING`.
5. In the AWS console, select `eu-west-1` and open **API Gateway → APIs → pv-eu1-dashboard → Stages → `$default`**. Open the invoke URL for the dashboard and append `/snapshot` for the JSON response. On a fresh stream, allow for checkpoints, the minute boundary, grace and a monitor refresh. The startup check sends six deliveries. Both readers discard one duplicate. The archive includes one late visit, so expect `probe.raw = 5` and `probe.live = 4`. A restored generator skips a completed check.
6. Confirm the latest minute advances and the three jobs checkpoint. For each job open **Managed Service for Apache Flink → Streaming applications → application → Apache Flink dashboard** in `eu-west-1`. The [public dashboard](Monitoring.md#shared-dashboard-in-aws) shows aggregate results. Each Flink UI requires AWS sign-in.

## Inputs

| Input | Default | Meaning |
| --- | ---: | --- |
| `destroy` | false | Delete the workload and all its data. Skip the build and ignore every traffic input. |
| `tps` | 1 | Whole original visits per second, 1–1000. One shard accepts 1,000 records per second, so deliveries above that, such as duplicates at 1000 TPS, are throttled and retried |
| `late_percent` | 0.1 | Percentage of original visits held back |
| `late_delay_minutes` | 2 | Whole minutes to hold delayed visits, 1–30 |
| `duplicate_percent` | 0.1 | Percentage sent twice with identical ID and bytes |
| `grace_seconds` | 5 | Seconds after a UTC minute ends before aggregation closes it, 0–3600 |

Percentages range from 0 to 100 with up to three decimal places. The expected queue of delayed deliveries, including duplicates, must stay at or below 20,000.

## Stop and restore one job

For an alert drill, stop `pv-eu1-agg` and watch the raw archive advance. Choose a normal **Stop** so Flink can take a [snapshot](https://docs.aws.amazon.com/managed-flink/latest/java/how-snapshots.html). Wait for `READY`, then choose **Run** and restore the latest snapshot. Check new checkpoints, the next published minute and alarm recovery. Stopping and starting applications leaves the Terraform resource identities intact.

To pause the whole pipeline, stop `pv-eu1-gen` first, let both readers catch up and then stop `pv-eu1-raw` and `pv-eu1-agg`. The last open minute may wait for new progress records. Expect job alarms during a deliberate stop. To resume, restore both readers, wait for `RUNNING`, then restore the generator. Kinesis retains records for 24 hours. A reader that falls further behind can lose unread records.

## Update or destroy

**Update.** Run from `main` with **destroy** unchecked after merging a code change or to change traffic settings. Run only one deployment against this state at a time. GitHub concurrency applies within a single repository. The S3 lock protects Terraform operations across runners. The workflow starts all three applications again, even if you stopped them before the update.

* Terraform uploads four objects under `artifacts/<run-id>-<attempt>/`. The applications and both Lambda functions reference the new keys. [Create before destroy](https://developer.hashicorp.com/terraform/language/meta-arguments/lifecycle#create_before_destroy) keeps the previous packages available until Terraform switches their consumers.
* Terraform deletes the superseded objects from the unversioned workload bucket. The workflow [lists versions](https://docs.aws.amazon.com/cli/latest/reference/s3api/list-object-versions.html) and fails unless the only entries under `artifacts/` are the four expected, nonempty, unversioned JARs with no delete markers. Normal updates preserve `raw/`, `agg/` and `monitor/`.
* A failed or cancelled apply can leave billable resources or both releases in place. Check the failed step and current application keys before retrying. If a stale key lies outside Terraform state, investigate it separately. The check never bulk-deletes an unknown prefix.

**Destroy.** Export any results you need first. Run from `main` with **destroy** checked. Terraform deletes the applications, stream, workload bucket with its archive and binaries, HTTP API, functions, schedule, alarms, workload roles and log groups. The private state bucket retains its history. The account's access role, permissions boundary, SNS subscription and budget survive.

Wait for a successful destroy and confirm the `pv-eu1-` workloads are gone in the selected region. If interrupted, confirm there is no active run, check the lock and dispatch **destroy** again. Keep the state intact for retries.

## Spending

At 1 TPS with a lightly used dashboard, plan for about **$0.80/hour running** or **$0.025/hour paused** with all three applications stopped. A full day running can cost about $19.20. These are planning estimates before credits and free allowances.

* Three applications use six [billable KPUs](https://aws.amazon.com/managed-service-apache-flink/pricing/) including orchestration. At [EU-1 rates](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonKinesisAnalytics/current/eu-west-1/index.json), that is $0.72/hour plus about $0.023/hour for 150 GB of running storage using a 720-hour month.
* The [provisioned Kinesis shard](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonKinesis/current/eu-west-1/index.json) costs about $0.017/hour even when idle. Monitoring, backups, retained [S3 data and requests](https://aws.amazon.com/s3/pricing/), public traffic and deployment time add variable charges.

Check remaining credits in Billing and configure an AWS budget for actual monthly spend before credits. [Email alerts can lag behind usage](https://docs.aws.amazon.com/cost-management/latest/userguide/budgets-managing-costs.html). They cannot cap charges or stop the stack.
