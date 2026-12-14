# Security for the personal AWS demo

Use this checklist with [foundation setup](AWS-Foundation.md) and [demo deployment](AWS-Deployment.md). Keep account identifiers, recipients, sign-in codes, session caches, plans, tokens and private outputs out of Git and PR comments. Use synthetic visits only.

## Who can do what

| Principal | Minimum access and boundary |
| --- | --- |
| Owner | Protect root with MFA and no access keys. Use a temporary, MFA-backed administrative session for initial setup. Use a separate short-lived recovery role for day-to-day operations. |
| GitHub Actions | Request an OIDC token only in the approved dispatch job. Permit starting the fixed controller and reading a sanitized receipt. The role cannot read Terraform state, start builds or modify IAM. The controller validates the request because an execution caller supplies its input. |
| Controller and backup schedule | Invoke the pinned apply or cleanup project only for an admitted run. Validate inputs again in AWS. Keep buildspec, environment, release digest and service roles outside caller control. |
| Terraform workers | Read the approved release and that run's state. Manage only tagged resources under the demo prefix and pass only named, bounded service roles to their specific services. Separate foundation administration from demo operations. |
| Generator | Write to the run's Kinesis stream. Read its own application artifact. |
| Raw and aggregation | Read the stream independently. Allow each job its own artifact, required logging and only the S3 read, metadata and conditional write operations for its own output prefix. |
| DuckDB monitor | Read bounded raw and aggregate prefixes and health signals. Publish only the sanitized snapshot and fixed metrics. No deployment permissions. |
| Dashboard handler | Read the single published snapshot and bundled static assets. No raw, stream, status-control or state access. |
| Operator | View the three application dashboards. Allow normal stop and restore for the selected run's aggregation application. Keep manual destroy privileges in the recovery role. |

Pin the expected personal account in the AWS provider and verify caller identity and `eu-west-1` before each write. Keep regional resources in EU-1. Restrict global IAM, billing and identity operations separately. Validate an exact GitHub OIDC audience, owner/repository identity, protected ref or environment and approved workflow using the [available AWS condition keys](https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_iam-condition-keys.html). Check the actual subject format, including immutable IDs. An environment subject can replace a branch subject. Enforce the allowed branches in environment rules too.

CI uses a read-only repository token. A fresh Git repository fetches the exact event SHA over HTTPS. The authorization header is scoped to GitHub and passed through the environment for one fetch. No token is written to the remote URL or Git configuration. Other actions are pinned to commit IDs. Protect changes to the default branch, workflow files and dependency manifests.

PR jobs have no AWS credentials. The post-merge check uses the successful `main` push, associated merged PR and reviewed tree and digest pair. Only the protected dispatch job can request an OIDC token. It runs without fetching source or executing PR artifacts. It verifies that an automatic request requires immediate teardown before sign-in. Keep the environment restricted to `main` and review its approval rules before enabling [automatic deployment](AWS-Foundation.md#enable-automatic-runs-after-merge).

## Trust and approvals

- Authenticate the laptop with [AWS CLI browser sign-in](https://docs.aws.amazon.com/cli/latest/userguide/cli-configure-sign-in.html) and an isolated cache. Verify the expected account with STS before reading or planning. A successful sign-in does not grant permission to apply a plan. Close the CLI session after the operation. Console and CLI sign-out are separate.
- Review the default branch, CI and both deployment workflows before granting access. The IAM trust policy requires the immutable repository and owner IDs, initiating owner ID, exact environment subject, `refs/heads/main`, STS audience, workflow name and the reusable `demo-dispatch.yml` job reference. A direct job cannot substitute for the [reusable workflow claim](https://docs.github.com/en/actions/reference/security/oidc). Verify these conditions with a controlled dispatch. Keep the environment and branch protected.
- The start request carries no arbitrary Terraform options, IAM role, buildspec, application name or storage path. A blank approved digest rejects all new starts. The controller computes a run ID from the execution name, compares the infrastructure digest, takes a conditional S3 lease and arms the guard before the first apply. GitHub can read the start and cleanup receipts. It cannot fetch run inputs or the backend.
- CodeBuild assumes the Terraform role with a mandatory 16-character `RunId` session tag. The worker policy uses `aws:PrincipalTag/RunId` for state, lock, run inputs, buckets, role names and service resources. API Gateway uses request tags on creation and resource tags on changes. Some list operations and CloudWatch metric reads require broader read access. Check service-level tagging behavior in the first isolated test before authorizing a timed session.
- Runtime roles require the foundation permissions boundary. The monitor and public handler have different permissions even though they share a JAR. Every application and Lambda uses the object version checked by the worker. The private release bucket is versioned. Publish only from a trusted revision using conditional creation.
- The foundation does not issue personal operator or emergency login credentials. Establish and test delegated recovery access before a run. The only access available during the initial review was an owner-approved isolated sign-in. New long-term credentials are unnecessary.

The dashboard API carries the run tags. Its `$default` stage uses a dedicated Terraform provider with the same region and account checks, without automatic tags. This avoids a denied tag request during `CreateStage`. The worker retains its existing restriction to the tagged API. The stage is part of the API and is removed with it.

## State and recovery

**GitHub starts the workflow. AWS keeps Terraform state.** A laptop may run a recovery plan against the same backend. It does not need a permanent credential or a running terminal during the demo.

1. Provision a separate private S3 state bucket in EU-1 with versioning, encryption, bucket-owner enforcement, full public access blocking and TLS-only access. Create it once with a reviewed bootstrap root and migrate that root's initial state from protected local storage. Verify the migration before removing the local copy. Never put this bucket in a demo destroy plan.
2. Keep distinct keys for the foundation and individual demos, for example `demo/<run-id>/terraform.tfstate`. Bind each run to its immutable configuration, variable set and provider lock. Use [native S3 locking](https://developer.hashicorp.com/terraform/language/backend/s3) with `use_lockfile = true` and `encrypt = true`. Scope listing to the prefix. Grant get and put on the state object, and get, put and delete on its `.tflock`. Deny routine deletion of state and old versions.
3. Do not upload state or saved plans to GitHub branches, issues, PRs, artifacts, caches or logs. [Plans and state may contain secrets](https://developer.hashicorp.com/terraform/language/manage-sensitive-data) even if output is marked sensitive. Supply credentials via the session. Use references to secrets when feasible. Treat the private backend and any email subscription state as sensitive.
4. Serialize the whole run separately from the short Terraform lock. The lease prevents two demos, a drill and a destroy from racing. Never hold a Terraform lock during the live wait. Record release digest, run ID, target account, backend coordinates and absolute expiry privately before apply. Permit the guard to recover a stale lease after the owner is confirmed inactive.
5. After an interrupted apply or destroy, check the controller and workers first. Use the [manual recovery procedure](AWS-Deployment.md#automatic-and-manual-cleanup). An empty state does not prove that AWS is empty. Compare inventory with the last good version, import a confirmed orphan when necessary and review a fresh destroy plan. Avoid blind version rollback, state removal or disabling locks. Use [force-unlock](https://developer.hashicorp.com/terraform/language/state/locking) only for a proven abandoned lock with its exact ID.
6. After verified cleanup, retain the final state and older versions for a bounded recovery window. Expire obsolete versions and private run artifacts according to that policy. Keep active and foundation keys protected. Retire the foundation separately only after checking all runs, preserving necessary receipts and deliberately migrating its state before retiring the backend.

## Public surface

- Require HTTPS on a regional API Gateway HTTP API. Expose only `GET /` and `GET /snapshot`. Keep assets self-contained. Reject input paths, query parameters and methods outside the contract. Use a fixed response schema, same-origin browser access and no client credentials.
- The dashboard is public to anyone with the URL. Suppress payloads, user and event IDs, URLs, raw keys, stack traces, account details, deployment controls and console links. Keep buckets private. Do not allow SQL, S3 paths or Lambda invocation parameters from a browser.
- Bound [API rates and bursts](https://docs.aws.amazon.com/apigateway/latest/developerguide/http-api-throttling.html), Lambda time, memory, concurrency and response size. Throttling is best effort. Limit exposure to the deployment and live window, observe unexpected traffic and close the routes early on abuse. Public GETs must never trigger a DuckDB scan.
- Keep Flink UIs behind AWS authentication. Allow only the run's filtered S3 notifications and schedule to invoke the monitor. Enforce source account and ARN restrictions. Restrict SNS publishing to authorized alarm sources and the controller. Confirm email separately and redact alert contents. Limit log retention and remove demo logs during cleanup.

## Spend and ownership

The controller requires an active Paid account, at least $10 in reported USD credits, a verified credit expiration more than three hours away, a current $90 account-wide custom budget excluding credits and refunds, a $90 actual-cost notification and pre-credit spending below $85. Unknown or insufficient data blocks new starts. The operator must separately verify eligible products, pending use and the recipient. [AWS Budgets](https://docs.aws.amazon.com/cost-management/latest/userguide/budgets-managing-costs.html) updates asynchronously. The budget edit date does not establish the age of the spend data. Neither the alert nor the admission checks enforce a hard spending ceiling. Cleanup remains available if the gate fails.

The foundation keeps the SNS alarm topic and a failure alarm independently of the demo. Confirm the SNS subscription after apply and verify alert delivery. A failed rollout remains a failed execution even after successful cleanup. A cleanup failure retains the lease for investigation. A verified state list and independent regional inventory are both required.

The existing `pageview-trial-access` CloudFormation stack owns the shared GitHub provider. The old trial workflows have been retired. Removing files from Git leaves that stack and its roles unchanged. The Terraform foundation reads the existing provider. Before retiring old roles, review their trust policies and all consumers. Retrieve the original template with `aws cloudformation get-template --stack-name pageview-trial-access --region eu-west-1` using an authorized read-only profile.

To retire the owner stack, retain and detach the shared provider first, then [import it into Terraform](https://developer.hashicorp.com/terraform/language/import) under a reviewed plan that preserves its identity. Avoid concurrent ownership. Preserve the account budget and unrelated providers.
