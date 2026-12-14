# Cloud security

## GitHub access

CI has read-only repository access. It runs the build in Docker on a hosted runner. Testcontainers uses that runner's Docker socket. A pull request never receives deployment credentials.

Only the owner can dispatch [AWS EU-1 Deployment](../.github/workflows/aws.yml) on `main`. Both workflows fetch with a masked, temporary Git authorization header and check the resulting commit. The AWS job rejects stale dispatches and uses [GitHub OIDC](https://docs.github.com/en/actions/how-tos/secure-your-work/security-harden-deployments/oidc-in-aws) for a short-lived role session. Keep root credentials, access keys, plans and state out of GitHub.

## Account prerequisites

These controls survive workload deletion. The deployment role cannot grant itself access or change the permissions boundary.

1. Protect the GitHub environment `aws-eu-1` with a branch rule allowing only `main`. Restrict changes to the workflow, Terraform and build inputs to trusted reviewers.
2. Trust GitHub's OIDC provider for role `pageview-deploy-eu1` only with the following [claim conditions](https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_iam-condition-keys.html). Use exact matches for `aud=sts.amazonaws.com`, `ref=refs/heads/main`, `environment=aws-eu-1`, `workflow=AWS EU-1 Deployment`, repository ID `1494074536` and both owner and actor ID `12655866`. Match the repository's immutable subject `repo:mduhovniy@12655866/pageview-streaming@1494074536:environment:aws-eu-1`.
3. Limit the role to the EU-1 resources in [the Terraform configuration](../infra/aws), the project-tagged HTTP API, and the state permissions below. Allow passing the six bounded workload roles only to their intended services. Keep permission to change GitHub trust, the boundary and the notification recipient with the account owner.
4. Set these environment variables. Confirm the SNS email subscription separately from the account budget notification.

| Variable | Value |
| --- | --- |
| `PAGEVIEW_AWS_ACCOUNT_ID` | The personal account's 12-digit ID, checked by the credentials action, backend and provider |
| `TF_STATE_BUCKET` | Private, encrypted and versioned S3 bucket in EU-1 |
| `ALARM_TOPIC_ARN` | Existing SNS topic accepting the account's `pv-eu1-` CloudWatch alarms |
| `WORKLOAD_BOUNDARY_ARN` | Account-managed IAM boundary for Flink, Lambda and Scheduler roles |

## State and data

The [S3 backend](https://developer.hashicorp.com/terraform/language/backend/s3) always uses `eu-west-1/terraform.tfstate`. Enable public access blocking and TLS enforcement. Keep state versions without expiry. Allow scoped bucket listing and read/write access to the state and its `.tflock`. Grant deletion only on the lock. The workflow serializes apply and destroy. Investigate a stuck lock before taking recovery action.

A separate, unversioned workload bucket holds `artifacts/`, `raw/`, `agg/` and `monitor/`. Keep versioning disabled there so [deletion removes the previous packages](https://docs.aws.amazon.com/AmazonS3/latest/userguide/DeletingObjects.html). The workload roles cannot read Terraform state. Destroy empties the workload bucket, including the archive.

## Public surface

API Gateway exposes throttled `GET /` and `GET /snapshot`. Anyone with the URL can see aggregate counts and job health. The serving Lambda reads the published snapshot only. The monitoring Lambda can read outputs and publish snapshots. Neither route accepts SQL or exposes individual events. Keep application administration and Flink dashboards behind AWS sign-in.

A public endpoint can incur charges. Check [costs and cleanup](AWS-Deployment.md#spending) before deployment.
