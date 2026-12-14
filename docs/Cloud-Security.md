# Cloud security

## GitHub access

[CI](../.github/workflows/ci.yml) has read-only repository access. Testcontainers uses the hosted runner's Docker socket. Pull requests and pushes to `main` run no AWS deployment steps.

Only the repository owner can run [AWS EU-1 Deployment](../.github/workflows/aws.yml) on `main`. Both workflows use a temporary masked Git header and verify the fetched commit. The deployment rejects stale revisions and uses [GitHub OIDC](https://docs.github.com/en/actions/how-tos/secure-your-work/security-harden-deployments/oidc-in-aws) to assume `pageview-deploy-eu1`. A laptop sign-in, browser session or network change has no effect on the runner's credentials. Keep root credentials, access keys, Terraform plans and state out of GitHub.

## Account prerequisites

These controls survive workload deletion. Review them before the first dispatch and after a repository transfer or workflow rename.

1. Protect the GitHub environment `aws-eu-1` with a branch rule allowing only `main`. Review changes to the workflow, build inputs and Terraform before merging.
2. Restrict the AWS role's [OIDC trust conditions](https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_iam-condition-keys.html) to `aud=sts.amazonaws.com`, `ref=refs/heads/main`, `environment=aws-eu-1`, `workflow=AWS EU-1 Deployment`, repository ID `1494074536` and owner and actor ID `12655866`. Match the immutable subject `repo:mduhovniy@12655866/pageview-streaming@1494074536:environment:aws-eu-1` exactly.
3. Limit the role to [the EU-1 stack](../infra/aws), the project-tagged HTTP API and the state permissions below. It can pass six bounded workload roles to their intended services. Keep changes to the trust policy, permissions boundary and notification recipient under account-owner control.
4. Set the following GitHub **environment variables**. Confirm the SNS subscription separately from the budget email.

| Variable | Value |
| --- | --- |
| `PAGEVIEW_AWS_ACCOUNT_ID` | Expected 12-digit account ID, checked by the credentials action, S3 backend and provider |
| `TF_STATE_BUCKET` | Private, encrypted and versioned S3 bucket in EU-1 |
| `ALARM_TOPIC_ARN` | Existing SNS topic accepting this account's `pv-eu1-` CloudWatch alarms |
| `WORKLOAD_BOUNDARY_ARN` | IAM permissions boundary for the three Flink roles, two Lambda roles and Scheduler role |

## State and data

| Storage | Access and lifecycle |
| --- | --- |
| [S3 state backend](https://developer.hashicorp.com/terraform/language/backend/s3) | Keep `eu-west-1/terraform.tfstate` and its versions without expiry. Allow scoped listing and read/write access to state and its `.tflock`. Grant deletion only on the lock. Workload roles have no access. |
| Workload bucket | Use private, encrypted, unversioned storage. The Flink roles can read their own JARs. Each reader writes to its own output prefix. Destroy empties this bucket, including `raw/`, `agg/`, `monitor/` and `artifacts/`. |

Block public access and require TLS on both buckets. The workflow serializes deployment and destroy. Check for an active job before investigating a stuck lock. Never delete state to recover from a failed run.

Keep versioning off on the workload bucket so [S3 permanently removes superseded objects](https://docs.aws.amazon.com/AmazonS3/latest/userguide/DeletingObjects.html). The deployment role needs `s3:ListBucketVersions` on this bucket for the post-apply audit. The audit checks `artifacts/` against the current Terraform output. It rejects old keys, object versions and delete markers. A previous release bucket, if present, stays outside the stack. Neither deploy nor destroy cleans unrelated buckets or expires state history.

## Public surface

API Gateway exposes only `GET /` and `GET /snapshot`, throttled to five requests per second with a burst of ten. Anyone with the URL can see aggregate synthetic data and job health. The serving function reads `monitor/latest.json`. The separate monitoring function reads the output files and publishes the snapshot. Neither endpoint accepts SQL or returns individual visits. Keep administration and Flink dashboards behind AWS sign-in.

Throttling reduces traffic but cannot cap spending. Check [costs and cleanup](AWS-Deployment.md#spending) before publishing the URL. Destroy the workload to remove the endpoint.
