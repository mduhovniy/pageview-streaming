# Implementation plan

The [local pipeline](Local-Deployment.md) runs on Kafka. The [EU-1 deployment](AWS-Deployment.md) uses Kinesis, three single-slot Managed Flink applications and DuckDB on Lambda. Use the checks below to decide when the managed demo is ready.

## Delivery and acceptance

| Stage | Status | Acceptance evidence |
| --- | --- | --- |
| 1. Preserve event and storage contracts | Passed locally | The Flink startup probe yields five unique raw visits and four live visits. Local verification compares the original payloads and sorted minute rows byte for byte and recounts them in DuckDB. |
| 2. Separate transport from counting | Passed locally | Kafka and Kinesis adapters pass the same envelope tests. Mixed settings fail at startup. Verify real shard arrival timestamps and reader lag in stage 6. |
| 3. Run the generator on Flink | Passed locally | `DataGeneratorSource` drives a single slot. Restore tests cover the pending queue, visit IDs, timestamps, grace period and duplicate bytes. |
| 4. Share the dashboard | Passed locally | The [DuckDB recount](Monitoring.md) shows live counts, late visits and provisional minutes. Compare aligned UTC windows against Grafana. |
| 5. Prepare access and releases | Foundation deployed | The first [foundation apply](AWS-Foundation.md) created 39 resources. State uses encrypted, versioned S3. The protected environment and short-lived dispatch role worked. Confirm the exact workflow name and approved digest for each new release. |
| 6. Verify a complete AWS cycle | Repeat after fixes | The first rollout failed during consumer startup and API stage creation. Destroy removed all 35 recorded resources. Independent checks confirmed cleanup after the controller lacked snapshot pagination. Require three running jobs, advancing checkpoints, the five-to-four probe, both routes, empty inventory and an automatic `destroyed` receipt before a timed run. |
| 7. Rehearse the live demo | Pending stage 6 | Start a timed run. [Stop and restore aggregation](AWS-Deployment.md#stop-and-restore-one-job), check peer progress, alert delivery and recovery, then verify cleanup at the original deadline. |

## Failure cases to exercise

- **Time.** Verify arrivals at +4.999 and +5.000 seconds with default grace, zero grace and a different configured wait. Stop consuming before a cutoff, append while paused and ensure replay uses the recorded arrival time. Advance empty windows using only progress. Exercise a busy shard and verify the two readers stay within the shared read budget.
- **Identity and publishing.** Check an equal payload with a new ID, a retry inside the one-hour horizon, and a retry outside it. Fail just after a successful S3 PUT and before the next checkpoint. Compare restored output with an uninterrupted run. Reject stale raw writes, preserve conflicting minute files and surface the conflict.
- **Recount.** Compare a minute spanning midnight, a raw-only postcode, a missing object and an older S3 event delivered last. Verify provisional numbers settle. An unavailable input must not display a false zero.
- **Lifecycle.** Reject durations of 0 or 61 for live runs. Ignore duration with immediate teardown. Fail during partial apply, readiness and destroy. Simulate GitHub disconnection, a stopped application at expiry, overlapping cleanup requests and an orphaned resource. Demonstrate manual recovery with the original backend.
- **Access.** Test an unmerged PR, direct push, rerun, unapproved tree, fork, a wrong account, a wrong region, insufficient budget and a stale release digest. Prove that the public API cannot read raw files, submit SQL or control jobs. Confirm cleanup still works when admission is blocked.

## Review evidence

For each authorized rollout, record the revision, inputs, UTC readiness and cleanup times, per-job health, anonymized totals, alert transitions and resource inventory. Reconcile charges when billing catches up. Exclude private state, credentials and personal identifiers from review artifacts. Close the demo only after the [cleanup checks](AWS-Deployment.md#automatic-and-manual-cleanup) pass.
