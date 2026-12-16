# Cloud security

## GitHub access

[CI](../.github/workflows/ci.yml) tests pull requests and pushes to `main` on GitHub-hosted runners. It has read-only repository access. It cannot request an AWS identity token. Both workflows fetch the expected revision using a temporary masked Git header.

Only the repository owner can start [AWS EU-1 Deployment](../.github/workflows/aws.yml) on `main`. GitHub always shows the branch selector for manual runs. The job condition skips any other branch, and the `aws-eu-1` environment rule and the AWS trust policy below also require `main`. A manual run checks the repository ID, actor, initiating user and current commit. It uses [GitHub OIDC](https://docs.github.com/en/actions/how-tos/secure-your-work/security-harden-deployments/oidc-in-aws) for a short-lived session. The deployment works independently of any laptop sign-in. Workflow inputs reach the shell through environment variables. Terraform validates their ranges before starting a deployment.

Protect `main` with a pull request, a passing **Build and test with Docker** check and blocks on branch deletion and force pushes. Review all changes to the workflows, build inputs and Terraform before merging. Require approval for outside contributors' workflows and restrict third-party actions to reviewed versions pinned by full commit SHA.

## Account prerequisites

These controls survive workload deletion. Review them after a transfer, repository rename or workflow change.

1. Set the repository Actions variables `DEPLOY_REPOSITORY_ID` and `DEPLOY_ACTOR_ID` to the numeric repository and owner IDs. The deployment job checks these values before it enters the `aws-eu-1` environment. Restrict that environment to the `main` branch and allow no tags.
2. Enable immutable [OIDC subjects](https://docs.github.com/en/actions/reference/security/oidc). Match the exact subject prefix reported by GitHub followed by `:environment:aws-eu-1`. In the AWS role's [trust policy](https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_iam-condition-keys.html), require `aud=sts.amazonaws.com`, `ref=refs/heads/main`, `environment=aws-eu-1`, `workflow=AWS EU-1 Deployment` and the numeric repository, owner and actor IDs. Keep each permitted subject paired with its repository ID in the same statement.
3. Limit `pageview-deploy-eu1` to [the EU-1 stack](../infra/aws), its tagged HTTP API and the state permissions below. Allow it to pass only the six bounded workload roles to their intended services. Keep trust policy changes, the permissions boundary and the notification recipient under account-owner control.
4. Store the four identifiers below as **environment secrets** under `aws-eu-1` so GitHub masks them in logs. Keep long-lived AWS credentials, Terraform plans and state out of GitHub. Confirm the SNS subscription separately from the budget email.

| Environment secret | Purpose |
| --- | --- |
| `PAGEVIEW_AWS_ACCOUNT_ID` | Deployment account checked by the credentials action, S3 backend and Terraform provider |
| `TF_STATE_BUCKET` | Private, encrypted, versioned S3 state bucket in EU-1 |
| `ALARM_TOPIC_ARN` | Existing SNS topic for the stack's CloudWatch alarms |
| `WORKLOAD_BOUNDARY_ARN` | Permissions boundary for three Flink roles, two Lambda roles and the scheduler role |

The workflow prints Terraform resource types and counts. It keeps raw diagnostics, state contents and dashboard links out of public logs. For a failure, check the affected service, the workload state and CloudTrail in the AWS console. Keep any detailed Terraform output in a private workspace.

## State and data

| Storage | Access and lifecycle |
| --- | --- |
| [S3 state backend](https://developer.hashicorp.com/terraform/language/backend/s3) | Keep `eu-west-1/terraform.tfstate` and its versions without expiry. Allow scoped listing and read/write access to state and its `.tflock`. Grant deletion only on the lock. Workload roles have no access. |
| Workload bucket | Use private, encrypted, unversioned storage. The Flink roles can read their own JARs. Each reader writes to its own output prefix. Destroy empties this bucket, including `raw/`, `agg/`, `monitor/` and `artifacts/`. |

Block public access and require TLS on both buckets. The workflow serializes deployment and destroy. Check for an active job before investigating a stuck lock. Never delete state to recover from a failed run.

Keep versioning off on the workload bucket so [S3 permanently removes superseded objects](https://docs.aws.amazon.com/AmazonS3/latest/userguide/DeletingObjects.html). The deployment role needs `s3:ListBucketVersions` on this bucket for the post-apply audit. The audit checks `artifacts/` against the current Terraform output. It rejects old keys, object versions and delete markers. A previous release bucket, if present, stays outside the stack. Neither deploy nor destroy cleans unrelated buckets or expires state history.

## Public surface

API Gateway exposes only `GET /` and `GET /snapshot`, throttled to five requests per second with a burst of ten. Anyone with the URL can see aggregate synthetic data and job health. The serving function reads `monitor/latest.json`. The separate monitoring function reads the output files and publishes the snapshot. Neither endpoint accepts SQL or returns individual visits. Keep administration and Flink dashboards behind AWS sign-in.

Throttling reduces traffic but cannot cap spending. Check [costs and cleanup](Deployment-AWS.md#spending) before publishing the URL. Destroy the workload to remove the endpoint.
