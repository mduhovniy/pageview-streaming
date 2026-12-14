# Prepare the EU-1 foundation

Set up the durable foundation once per account. The first apply on 13 December 2026 created **39 resources** with no updates or deletes, then migrated the encrypted state to S3. For an existing deployment, use the remote backend from the start. Follow [AWS deployment](AWS-Deployment.md) for each run.

| Planned group | Terraform entries | What stays after a demo |
| --- | ---: | --- |
| Storage | 14 | Two private versioned buckets, encryption, TLS policies, public access blocks, ownership and lifecycle rules |
| Identity | 13 | Six roles, six inline policies and one permissions boundary |
| Orchestration | 5 | Controller Lambda, Standard state machine, scheduler group, two CodeBuild projects |
| Monitoring | 7 | Three log groups, failure alarm, SNS topic, topic policy and one optional email subscription |

Without a recipient the count drops by one. No Flink application, data stream, public route or active schedule belongs to this plan. The foundation reads the existing GitHub OIDC provider. Keep its [owner stack](Cloud-Security.md#spend-and-ownership) in place while it is in use. The existing cost budget and account plan are outside Terraform.

## Prepare a private planning session

Use Python 3.13 with pip to stage the controller before Terraform reads it. The hash-locked [SDK dependencies](../infra/foundation/controller/requirements.txt) include the Flink `ListSnapshots` paginator. An older runtime SDK failed that check after a successful destroy. The build verifies pagination locally. Use [the Lambda packaging guidance](https://docs.aws.amazon.com/lambda/latest/dg/python-package.html) when refreshing the dependency set. Keep `.build` out of Git and prepare it from the reviewed revision in a clean directory.

For an existing foundation, preserve the current approved digest, credit expiry, alert recipient and account inputs. After extracting the reviewed source as shown below, prepare the package, skip the local backend override and initialize the [remote state](#apply-only-after-the-owner-approves-the-exact-plan) with `-reconfigure`. Review the complete plan before applying. The role trust condition must match the exact `EU-1 demo` workflow name. A name change takes effect on AWS only after the foundation update.

Use Bash, AWS CLI v2 with [console sign-in](https://docs.aws.amazon.com/cli/latest/userguide/cli-configure-sign-in.html), Terraform 1.17.3 and the checked-in provider locks. Use a trusted, reviewed commit. Keep the laptop encrypted. For ongoing work use a temporary delegated administrator or recovery session. A demo dispatch never requires a root sign-in. Close each session after use. Do not create root access keys or send sign-in codes in chat.

1. Confirm the personal account number independently in Billing. Check the Paid plan, current eligible credits, their earliest expiration, the active $90 pre-credit cost budget and the alarm recipient. Billing data can lag. Keep the original $100 allowance even when the balance is larger.
2. In EU-1 check access to Managed Flink and service quotas for three applications, one provisioned Kinesis shard, small ARM CodeBuild, and Lambda. Check for existing foundation resources and state. **Stop if a foundation already exists.** Reconnect to its S3 backend instead of creating a second local state.
3. Start a fresh shell without inherited AWS keys, endpoint overrides, Terraform variables or provider overrides. Keep private inputs and the working directory outside the repository. Set the expected account before logging in.

```bash
set -euo pipefail
umask 077
read -rp 'Personal AWS account number > ' account
[[ "$account" =~ ^[0-9]{12}$ ]] || exit 1
private=$(mktemp -d)
mkdir -p "$private/session/cache" "$private/src"
export AWS_CONFIG_FILE="$private/session/config"
export AWS_SHARED_CREDENTIALS_FILE="$private/session/empty"
export AWS_LOGIN_CACHE_DIRECTORY="$private/session/cache"
export AWS_EC2_METADATA_DISABLED=true AWS_IGNORE_CONFIGURED_ENDPOINT_URLS=true
export AWS_PAGER="" AWS_REGION=eu-west-1 AWS_DEFAULT_REGION=eu-west-1
touch "$AWS_SHARED_CREDENTIALS_FILE"
cat > "$AWS_CONFIG_FILE" <<'CONFIG'
[profile foundation-signin]
region = us-east-1
[profile foundation-plan]
region = eu-west-1
credential_process = aws configure export-credentials --profile foundation-signin --format process
CONFIG
aws login --profile foundation-signin --region us-east-1
export AWS_PROFILE=foundation-plan
[[ "$(aws sts get-caller-identity --query Account --output text)" == "$account" ]] || exit 1
aws freetier get-account-plan-state --region us-east-1 \
  --query '[accountPlanType,accountPlanStatus,accountPlanRemainingCredits]'
aws budgets describe-budget --region us-east-1 --account-id "$account" \
  --budget-name pageview-trial-90 --query 'Budget.[BudgetLimit,CalculatedSpend,TimePeriod]'
aws kinesisanalyticsv2 list-applications --query 'length(ApplicationSummaries)'
```

Confirm eligibility in Billing or with [GetCredits](https://docs.aws.amazon.com/aws-cost-management/latest/APIReference/API_billing_GetCredits.html). The Paid-plan API can omit a plan expiry even when individual credits have end dates. Enter the earliest applicable credit expiration in UTC. The email is optional. A new SNS subscription requires separate confirmation even if the budget email is active.

```bash
export TF_VAR_expected_account_id="$account" TF_VAR_region=eu-west-1
read -rp 'Eligible credit expiry (YYYY-MM-DDTHH:MM:SSZ) > ' TF_VAR_credits_valid_until
read -rp 'Optional SNS notification email > ' TF_VAR_alarm_email
export TF_VAR_credits_valid_until TF_VAR_alarm_email
export TF_VAR_approved_release_digest=""
git archive HEAD -- infra/foundation | tar -xf - -C "$private/src"
root="$private/src/infra/foundation"
python3 -I "$root/controller/prepare.py"
# Only for the first bootstrap of an empty account
printf 'terraform {\n  backend "local" {}\n}\n' > "$root/backend_override.tf"
terraform -chdir="$root" init -lockfile=readonly -input=false
terraform -chdir="$root" validate
terraform -chdir="$root" plan -input=false -out="$private/foundation.tfplan"
terraform -chdir="$root" show "$private/foundation.tfplan"
```

**Stop here for owner review.** Inspect changes and all trust policies privately. Some policy values depend on ARNs assigned at apply. Validate the resulting policies before enabling starts. A plan contains sensitive data even when the terminal hides values. Never send the binary plan to GitHub. When stopping after review, sign out and remove the private planning directory after checking that no state was created.

## Apply only after the owner approves the exact plan

Use the same protected session and reviewed plan. If the revision, account, role, time limits or inputs changed, make a fresh plan and repeat review. **On any partial apply retain the local state securely.** Resolve the failure before cleanup. No automated trap should delete that state.

```bash
terraform -chdir="$root" apply "$private/foundation.tfplan"
bucket=$(terraform -chdir="$root" output -raw state_bucket)
[[ "$bucket" == "pageview-demo-tfstate-$account-eu-west-1" ]] || exit 1
terraform -chdir="$root" state list | sort > "$private/before"
mv "$root/backend_override.tf" "$private/local-backend.bak"
terraform -chdir="$root" init -migrate-state -lockfile=readonly \
  -backend-config="bucket=$bucket" -backend-config="key=foundation/terraform.tfstate" \
  -backend-config="region=eu-west-1" -backend-config="encrypt=true" \
  -backend-config="use_lockfile=true" -backend-config="allowed_account_ids=[\"$account\"]"
terraform -chdir="$root" state list | sort > "$private/after"
diff -u "$private/before" "$private/after"
aws s3api head-object --bucket "$bucket" --key foundation/terraform.tfstate \
  --expected-bucket-owner "$account" --query '[VersionId,ServerSideEncryption]'
terraform -chdir="$root" plan -lock-timeout=1m -detailed-exitcode
```

Verify the migrated state has the same resources, an encrypted object version and a zero-change plan with [S3 native locking](https://developer.hashicorp.com/terraform/language/backend/s3). Remove the local copy only after these checks. For an existing foundation use the same backend arguments with `-reconfigure` and a clean working tree, with no local override. Supply the current private input values on every subsequent plan, including the approved digest if already enabled.

## Publish and authorize one release

1. From the trusted repository root run `scripts/demo/build-release.sh`. It reads committed files at `HEAD`, builds four JARs and writes `out/release/<digest>/`. Inspect `REVISION`, `SHA256SUMS` and the Terraform file list inside `bundle.tgz`. Verify that this is the intended reviewed revision. Protect the release bucket from untrusted writers.
2. After authorization, upload only the verified files to the foundation bucket. The run controller checks the bundle digest, copies its infrastructure to the private run prefix and hands the worker a fixed run ID. The worker verifies all four JARs and pins the S3 version of each download. Destroy needs only the run inputs, infrastructure and state.

```bash
read -rp 'Reviewed bundle SHA-256 > ' digest
[[ "$digest" =~ ^[0-9a-f]{64}$ ]] || exit 1
artifacts=$(terraform -chdir="$root" output -raw artifact_bucket)
[[ "$artifacts" == "pageview-demo-artifacts-$account-eu-west-1" ]] || exit 1
(
  cd "out/release/$digest"
  echo "$digest  bundle.tgz" | shasum -a 256 -c -
  [[ "$(tar -xOf bundle.tgz REVISION)" == "$(git rev-parse HEAD)" ]] || exit 1
  tar -xOf bundle.tgz SHA256SUMS | shasum -a 256 -c -
  for file in pageview-generator-stream.jar pageview-raw-stream.jar \
    pageview-postcode-agg-stream.jar pageview-monitoring-lambda.jar bundle.tgz; do
    aws s3api put-object --bucket "$artifacts" --key "release/$digest/$file" \
      --body "$file" --if-none-match '*' --expected-bucket-owner "$account" \
      --server-side-encryption AES256 --checksum-algorithm SHA256 --query VersionId
  done
)
```

3. Enable a digest only by a separate reviewed foundation plan with `TF_VAR_approved_release_digest="$digest"` exported. Keep the blank default while validation is pending. Review any other differences before applying. Never approve a second release during a live run.
4. Configure the protected `aws-demo` environment with a main-only deployment rule and approval controls before dispatch. Confirm the repository plan supports the protections. Supply the following GitHub variables from the private outputs. Never copy credentials, plan files, subscription email or Terraform state to GitHub.

| Variable | Source |
| --- | --- |
| `PAGEVIEW_AWS_ACCOUNT_ID` | Independently verified personal account |
| `DEMO_DISPATCH_ROLE_ARN` | `terraform output -raw dispatch_role_arn` |
| `DEMO_STATE_MACHINE_ARN` | `terraform output -raw state_machine_arn` |
| `DEMO_ARTIFACT_BUCKET` | `terraform output -raw artifact_bucket` |

5. Verify the default branch contains the reviewed CI and both deployment workflows. Confirm OIDC conditions and recovery access. The first authorized run should use `operation=start`, `teardown=true` and the approved release digest. Check the cleanup receipt and regional inventory before starting a timed demo.

## Enable automatic runs after merge

1. Keep `DEMO_MERGE_RELEASE` unset while preparing access. For a new release, build from the reviewed PR revision with the latest `main` changes incorporated. Review, upload and authorize the digest using the procedure above.
2. Copy the value printed after `DEMO_MERGE_RELEASE=` by `scripts/demo/build-release.sh` into **Settings → Secrets and variables → Actions → Variables** as a **repository variable** with that name. It must be visible to the read-only check before the protected environment is entered. The value is `<Git tree ID>:<bundle SHA-256>`. Both are public identifiers. Keep the role, account, state machine and bucket variables on the protected environment.
3. After the owner merges, [the workflow](AWS-Deployment.md#automatic-run-after-merge) checks the final tree, including changes from the base branch. This works even if the merge creates a new commit ID. If the content changed, review and authorize a fresh release. A stale variable cannot deploy the previous release. Each new tree needs its own approved release.
4. Watch **EU-1 demo** for the verified cleanup receipt. An environment with required reviewers waits for approval. Removing `DEMO_MERGE_RELEASE` disables future automatic requests. This does not interrupt cleanup or disable manual recovery.

## End the laptop session

Run `aws logout --profile foundation-signin` and remove the private login cache. Sign out of the AWS console separately when finished. Discard plans and local copies only after verifying any created state has migrated. Future GitHub runs obtain a new temporary identity via OIDC. Restarting a laptop or changing networks does not interrupt the AWS timer. A future laptop operation may require a new browser sign-in.
