# Cloud security

[CI](../.github/workflows/ci.yml) has read-only repository access and runs without AWS credentials. Only [AWS EU-1 Deployment](../.github/workflows/aws.yml) requests an identity token. It uses [GitHub OIDC](https://docs.github.com/en/actions/how-tos/secure-your-work/security-harden-deployments/oidc-in-aws) to assume `pageview-deploy-eu1` for a short session. Laptop credentials play no part.

## Account prerequisites

These settings stay in place after [workload destroy](Deployment-AWS.md#after-destroy). Recheck them after a repository transfer or a change to the workflow, owner or environment.

1. Set Actions variables `DEPLOY_REPOSITORY_ID` and `DEPLOY_ACTOR_ID` to the numeric repository and owner IDs. Only the owner can dispatch from `main`. The workflow checks the initiating user and fetches the expected revision. Restrict environment `aws-eu-1` to `main` and allow no tags.
2. Use [immutable OIDC subjects](https://docs.github.com/en/actions/reference/security/oidc). In the [role trust policy](https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_iam-condition-keys.html), match the exact repository subject ending in `:environment:aws-eu-1`, audience `sts.amazonaws.com`, ref `refs/heads/main`, workflow `AWS EU-1 Deployment`, environment and numeric repository, owner and actor IDs. Pair each permitted subject with its own repository ID.
3. Keep the private, encrypted and versioned state bucket in Ireland. Separate account setup from the [workload](../infra/aws). Keep control of the deploy role trust, permissions boundary and alarm recipients with the account owner.
4. Allow `cloudwatch.amazonaws.com` to publish to the existing Standard SNS topic only from the deployment account and matching `eu-west-1` alarm ARNs for `pv-eu1-*`. Confirm the email subscription. Budget email uses a separate mechanism.
5. Store these four identifiers as **environment secrets** under `aws-eu-1`.

| Secret | Used for |
| --- | --- |
| `PAGEVIEW_AWS_ACCOUNT_ID` | Account checks in the credentials action, state backend and Terraform provider |
| `TF_STATE_BUCKET` | Private S3 state backend |
| `ALARM_TOPIC_ARN` | SNS destination for CloudWatch alarms and recoveries |
| `WORKLOAD_BOUNDARY_ARN` | IAM permissions boundary for the six workload roles |

Protect `main` with pull requests and a passing **Build and test with Docker** check. Block force pushes and deletion. Review changes to workflows, Terraform and build inputs. The workflow pins external actions by commit and logs resource types and counts. Keep credentials, state, plans and detailed diagnostics private.

## State and data

**State bucket.** The [S3 backend](https://developer.hashicorp.com/terraform/language/backend/s3) keeps `eu-west-1/terraform.tfstate` and its history. Grant the deploy role scoped listing, read/write on that key, and read/write/delete on `eu-west-1/terraform.tfstate.tflock`. Keep `foundation/terraform.tfstate` and its lock owner-only. Workload roles need no state access. Before investigating a lock, check for an active workflow. Preserve state for retries.

**Workload bucket.** Both buckets block public access and require TLS. The workload bucket is encrypted and unversioned. The release audit needs `s3:ListBucketVersions` to check that only the current four artifacts remain. Incomplete multipart uploads expire after seven days. Destroy empties and deletes the workload bucket, including raw data, results, monitor files and JARs.

The deploy role may pass only the six bounded roles to the intended services. Check **both** the role policies and the permissions boundary. The boundary limits what a role can use. It grants nothing by itself.

| Workload role | Access |
| --- | --- |
| [Generator and two readers](../infra/aws/flink.tf) | Each reads its JAR. The generator writes to Kinesis and the readers poll it. Each reader lists its own S3 prefix and needs `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject`, `s3:AbortMultipartUpload` and `s3:ListMultipartUploadParts` on its own `raw/*` or `agg/*` objects. `s3:ListBucketMultipartUploads` applies to the workload bucket. |
| [Monitor](../infra/aws/monitoring.tf) | Lists and reads the outputs, reads application health and metrics, and can get and put only these monitoring objects under `monitor/` — `latest.json`, `part-counts.json` and `status.json`. |
| Dashboard | Reads `monitor/latest.json` only. Its list permission supports missing-object detection. |
| Scheduler | Invokes the monitor function. |

## Public surface

Anyone with the API URL can read aggregate synthetic counts and job health via `GET /` and `GET /snapshot`. Neither route accepts SQL or exposes individual payloads, the count cache or refresh status. Keep administration and Flink dashboards behind AWS sign-in.

API Gateway throttles requests to five per second with a burst of ten. This limits traffic without imposing a spending cap. Check [costs and cleanup](Deployment-AWS.md#spending) before sharing the URL.
