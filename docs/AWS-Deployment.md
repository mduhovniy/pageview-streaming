# Deploy the full demo in EU-1

Use [the existing foundation](AWS-Foundation.md) for each release. **EU-1** means `eu-west-1` in all API calls, ARNs, SDK settings and Terraform providers. Each run provisions three Managed Flink applications, one Kinesis shard, a private data bucket and the [monitoring stack](Monitoring.md).

Terraform sets parallelism to one and enables checkpoints every 10 seconds with a minimum pause of 5 seconds for each application. When Flink locks the configuration, the jobs keep the runtime settings, including the checkpoint timeout, failure tolerance and retention policy. Changing those values in the job causes Flink to reject it at submission. For local runs, `CHECKPOINT_INTERVAL_SECONDS` still controls the interval.

## Choose a run

| Trigger | Result | Cleanup |
| --- | --- | --- |
| Open or updated PR | Java and controller tests, image builds, secret scan and offline Terraform validation | No AWS resources |
| Owner merges a PR into `main` | Successful push CI can start the full approved release automatically | Verify the pipeline and destroy immediately |
| Owner starts **EU-1 demo** on `main` | Run the full approved release with the inputs below | Verify and destroy immediately or keep live for 1–60 minutes after readiness |
| Owner requests `operation=cleanup` | End an existing run by ID | Use its original locked state and release |

## Automatic run after merge

[CI](../.github/workflows/ci.yml) runs on PRs and pushes to `main`. [EU-1 demo](../.github/workflows/demo.yml) listens for a [completed CI run](https://docs.github.com/en/actions/reference/workflows-and-actions/events-that-trigger-workflows#workflow_run) on `main`. It accepts only a successful first push build for the current revision in the owner’s repository. It [checks the associated PR](https://docs.github.com/en/rest/commits/commits#list-pull-requests-associated-with-a-commit) and requires an actual merge into `main`. Deleting the source branch after merge is safe.

Set `DEMO_MERGE_RELEASE` as described in [foundation setup](AWS-Foundation.md#enable-automatic-runs-after-merge). An empty value leaves cloud runs disabled after merge. A mismatch fails before AWS sign-in. The merged tree must match the reviewed release. A direct push, stale build, failed CI run or rerun cannot deploy. No PR artifact or branch name is used to select a release.

The automatic request fixes `operation=start` and `teardown=true` and uses the controller’s traffic defaults. Environment approval rules still apply. The [dispatch job](../.github/workflows/demo-dispatch.yml) requires a verified cleanup receipt to report success. If the job times out, inspect the execution and lease before requesting anything else.

## Inputs

Enter percentages as percentages. For example, `0.1` means one in a thousand. The traffic and aggregation defaults also apply locally.

| Workflow input | Default | Meaning |
| --- | --- | --- |
| `operation` | `start` | Choose `cleanup` for an existing run. Supply only its run ID. |
| `release_digest` | empty | Required for a manual start. Use the approved SHA-256 of `bundle.tgz`. |
| `run_id` | empty | Required for cleanup. Copy the 16-character run ID from the private Actions summary. |
| `teardown` | `false` | If true, verify the full stack once and go directly to cleanup. Ignore the duration field entirely. Early cleanup of an existing run is a separate action. |
| `tps` | `1` | 1–50 logical visits per second, whole numbers only. Duplicate deliveries and progress records are extra. |
| `late_percent` | `0.1` | Fraction of original visits to hold, expressed as a percentage from 0 to 100. |
| `late_delay_minutes` | `2` | Hold selected visits for 1–30 whole minutes. Preserve the visit timestamp. |
| `duplicate_percent` | `0.1` | Percentage from 0 to 100 of original visits to repeat once with identical bytes and ID. |
| `grace_seconds` | `5` | Add 0–3,600 whole seconds to the end of each UTC minute. |
| `destroy_after_minutes` | `30` | Whole minutes from confirmed readiness to the start of cleanup. Maximum **60**. |

Resolve `stream_backend` once in deployment configuration, `kafka` for Compose and `kinesis` for this AWS profile. Pass it to the generator sink and both consumer sources. [Connector settings](pageviews-architecture.md#select-the-stream-at-deployment) are configurable without editing job logic. Reject inconsistent combinations before apply. Never infer a target from ambient AWS credentials.

Percentages allow up to three decimals. The controller rejects an expected delayed queue above 20,000 records including duplicate copies. A held visit can still arrive inside the grace period. A high delay relative to the live window may leave visits queued when the generator stops. The default 30-minute interval averages only 1.8 delayed visits and 1.8 duplicate visits.

## One-time preparation

Follow the [foundation guide](AWS-Foundation.md) for the isolated sign-in, account and credit checks, plan review, private state migration, release publication and protected GitHub environment. See [security](Cloud-Security.md) and the [cost model](AWS-Costs.md) before enabling starts.

## Start and observe

1. For a manual run, in **Actions → EU-1 demo → Run workflow** select the reviewed `main` revision, `operation=start`, `teardown=true` for the first test and the approved release digest. Leave traffic inputs at defaults. Only the owner can initiate the reusable dispatch job. Re-running a workflow attempt cannot start another deployment.
2. The controller in EU-1 rechecks the account plan, available credits, budget and alert, input bounds and release digest. It rejects an existing lease. A stale lease requires investigation. It records inputs and arms a one-time [backup schedule](https://docs.aws.amazon.com/scheduler/latest/UserGuide/schedule-types.html) before the apply build. Initially allow 40 minutes for rollout, the requested live duration and five minutes of guard slack.
3. A [Standard Step Functions execution](https://docs.aws.amazon.com/step-functions/latest/dg/connect-codebuild.html) starts the fixed CodeBuild worker. It verifies the infrastructure bundle and the four JARs, pins their S3 versions, initializes the locked S3 backend and applies the reviewed Terraform configuration. The two consumers start before the continuously running generator.
4. The acceptance test requires one active provisioned shard, all three distinct applications running, fresh telemetry and increasing completed checkpoint IDs for each job. The generator reserves a minute near the configured cutoff, sends four distinct visits and a full duplicate, then releases a fifth distinct visit after cutoff. The monitor must report **five raw and four live** in the separate probe. The worker checks both public routes and rejects unexpected response codes or exposed identifiers. A regular live minute can be empty even when the probe succeeds. The readiness poll has a 15-minute timeout within the 40-minute build.
5. If rollout or readiness fails, cleanup starts and a successful destroy still leaves the rollout marked failed. On success, the controller records `ready_at` and `destroy_at`. For an immediate test, cleanup starts at once. For a timed run, Actions shows the dashboard URL, three private Flink console links and the cleanup deadline. A successful handoff to a timed run means ready. Check its final receipt separately.
6. AWS waits until `ready_at + destroy_after_minutes`. The backup targets five minutes after the scheduled cleanup start. Both paths share a cleanup claim. Closing the laptop, cancelling the GitHub viewer or stopping a job cannot extend the deadline. Use `operation=cleanup` with the active run ID to end a ready run early. Check the private receipt before treating a duplicate request as complete.

For example, if deployment starts at 14:00 UTC and passes checks at 14:10, cleanup starts at 14:40 by default, 15:10 at maximum duration or 14:10 with immediate teardown. Destruction takes additional time.

## Stop and restore one job

Use **aggregation** for the drill. Run it early enough to allow a stop, at least two health samples, restart, replay and verification. Keep the producer and raw job running throughout. A normal stop is a controlled interruption. It does not simulate a JVM crash or prove automatic failover.

1. Verify recent completed checkpoints, enabled [system snapshots](https://docs.aws.amazon.com/managed-flink/latest/java/how-snapshots.html), low lag and a fresh published minute. Record the latest raw count, minute, peer statuses and deadline.
2. In the EU-1 Managed Flink console select this run's aggregation application and choose **Stop**. Use a [normal stop](https://docs.aws.amazon.com/managed-flink/latest/apiv2/API_StopApplication.html) with `Force=false`. Wait for `READY` and verify a successful stop snapshot. Force stop skips that snapshot. Never delete the application or reset the stream.
3. Observe raw continuing to grow, a stalled aggregate timestamp, a health alarm and the SNS notification if subscribed. A separate health checker must poll application status, because a stopped job can stop reporting its own metrics. The dashboard should mark counts as stale.
4. Start the **same application** with [restore from latest snapshot](https://docs.aws.amazon.com/managed-flink/latest/apiv2/API_ApplicationRestoreConfiguration.html). Keep the artifact, operator IDs, stream and state schema unchanged. If the expected snapshot is missing or restore fails, report the failure and let cleanup proceed. Avoid a fresh start that could hide lost counts.
5. Verify `RUNNING`, new completed checkpoints, lag returning to baseline, missing populated minutes appearing once, a fresh DuckDB comparison and an alarm recovery notification. Compare the gap with known late and invalid records. Do not extend the timer to finish the drill.

**Terraform still knows the application.** A stop changes AWS runtime status. Flink snapshots hold processing state. Terraform state holds the resource identity and configuration. The [pinned provider](https://github.com/hashicorp/terraform-provider-aws/blob/v6.75.0/internal/service/kinesisanalyticsv2/application.go) reads status and deletes by name and creation timestamp. An unchanged apply is unreliable as a restart mechanism. Destroy can target a stopped application. If a transition is in progress, wait for a stable status and retry with the same state.

For a Terraform-controlled drill, use two reviewed applies against that run with [`start_application`](https://github.com/hashicorp/terraform-provider-aws/blob/v6.75.0/website/docs/r/kinesisanalyticsv2_application.html.markdown) false, then true with latest-snapshot restore. Require a plan affecting only aggregation and serialize it with cleanup. Choose one control method per drill. Disable new drill actions when teardown begins.

## Automatic and manual cleanup

A successful destroy and a successful rollout are different results. For `teardown=true` require a `destroyed` receipt, no current lease, no scheduled backup and no remaining resources. The controller deliberately waits for the tag index to catch up with service deletions. A tag can outlive a deleted application by several minutes. On `CleanupFailed`, check the original worker log and the service APIs before taking any recovery action. Never start a second stack to repair the first.

The normal deadline, rollout failure, early cleanup and backup schedule converge on the same run. The controller claims cleanup with an S3 conditional write. The destroy worker uses the same locked state and verified infrastructure as apply. Application JARs are unnecessary for destroy. Terraform removes the public API, three applications, Kinesis stream, data bucket and objects, alarms, run roles, monitor, schedule and logs. It can discard pending delayed visits and the final incomplete minute.

The worker checks for empty Terraform state. The controller independently queries service inventories, data bucket existence and resource tags. A failed check holds the lease and fails the execution. Investigate and retry cleanup for the same run. Check enhanced snapshots separately. Keep independent enhanced snapshots disabled. The private run record and recovery bundle remain for 30 days. The controller records the outcome under `runs/<run-id>/receipt.json`. Verify the execution is terminal and the lease absent as well as checking the receipt. The foundation and its alert remain until separately retired.

**If the workflow disappears**, look up the run ID in the controller and request cleanup first. If the controller is unavailable, an authorized operator can run the following recovery sequence locally using the saved release bundle. Use the recorded immutable revision, the exact run inputs and a temporary recovery role. Confirm no other writer is active, acquire the same run lease and verify the personal account, region, bucket and key. Keep the backend settings, input file and plan in a private directory outside Git.

```bash
# From the verified release under infra/demo, with the approved recovery profile and private paths set
umask 077
aws sts get-caller-identity --region eu-west-1
export TF_VAR_permissions_boundary_arn="arn:aws:iam::$EXPECTED_ACCOUNT_ID:policy/pageview-demo-run-boundary"
terraform init -reconfigure -backend-config="$RUN_BACKEND_FILE" -lockfile=readonly
terraform state list
terraform plan -destroy -lock-timeout=5m -var-file="$RUN_INPUT_FILE" -out="$PRIVATE_DIR/destroy.tfplan"
terraform show "$PRIVATE_DIR/destroy.tfplan"
```

Stop if the list is empty unexpectedly, a resource belongs to another run, or the plan includes the foundation. Reconcile against AWS inventory. Review the saved plan privately, then execute it once.

```bash
terraform apply -lock-timeout=5m "$PRIVATE_DIR/destroy.tfplan"
terraform state list
```

Confirm an empty demo state **and** no matching AWS inventory by service, tag and run prefix. Check the public URL is gone and no active worker or future trigger can recreate the run. Release the lease, remove local plan material securely and sign out. If necessary, reconcile orphaned resources by exact identity under operator review. Preserve the state versions for recovery. Never delete the backend to fix a failed destroy. See [state recovery safeguards](Cloud-Security.md#state-and-recovery).
