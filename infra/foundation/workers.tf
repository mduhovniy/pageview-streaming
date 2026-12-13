# ---------------------------------------------------------------- fixed apply and destroy workers

locals {
  # AWS IAM policy variables are resolved only when STS issues the worker's tagged session.
  run_id      = "$${aws:PrincipalTag/RunId}"
  demo_prefix = "pv-${local.run_id}"
  run_bucket  = "arn:aws:s3:::${local.demo_prefix}-${local.account}-${var.region}"
  workers = {
    apply   = { timeout = 40 }
    destroy = { timeout = 60 }
  }
}

data "aws_iam_policy_document" "codebuild_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["codebuild.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.account]
    }
    condition {
      test     = "ArnEquals"
      variable = "aws:SourceArn"
      values   = [for action in keys(local.workers) : "arn:aws:codebuild:${var.region}:${local.account}:project/${var.name_prefix}-${action}"]
    }
  }
}

resource "aws_iam_role" "worker" {
  name               = "${var.name_prefix}-worker"
  assume_role_policy = data.aws_iam_policy_document.codebuild_assume.json
}

# The fixed builds can only obtain a session for one run. No untagged worker has state access.
resource "aws_iam_role" "terraform" {
  name = "${var.name_prefix}-terraform"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { AWS = aws_iam_role.worker.arn }
      Action    = ["sts:AssumeRole", "sts:TagSession"]
      Condition = {
        StringLike                  = { "aws:RequestTag/RunId" = "????????????????" }
        StringNotLike               = { "aws:RequestTag/RunId" = ["*/*", "*:*"] }
        "ForAllValues:StringEquals" = { "aws:TagKeys" = ["RunId"] }
      }
    }]
  })
}

resource "aws_iam_role_policy" "bootstrap" {
  role = aws_iam_role.worker.id
  name = "fixed-build"
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      { Effect = "Allow", Action = ["sts:AssumeRole", "sts:TagSession"], Resource = aws_iam_role.terraform.arn },
      { Effect = "Allow", Action = ["logs:CreateLogStream", "logs:PutLogEvents"], Resource = "${aws_cloudwatch_log_group.workers.arn}:*" }
    ]
  })
}

# Every role a worker creates must carry this boundary, so a run can never mint broader access than the demo needs.
data "aws_iam_policy_document" "demo_boundary" {
  statement {
    sid = "DemoServices"
    actions = [
      "kinesis:DescribeStream", "kinesis:DescribeStreamSummary", "kinesis:ListShards", "kinesis:GetShardIterator",
      "kinesis:GetRecords", "kinesis:PutRecord", "kinesis:PutRecords",
      "kinesisanalytics:DescribeApplication",
      "cloudwatch:PutMetricData", "cloudwatch:GetMetricStatistics",
      "logs:CreateLogStream", "logs:PutLogEvents", "logs:DescribeLogStreams", "logs:DescribeLogGroups",
      "lambda:InvokeFunction",
    ]
    resources = ["*"]
    condition {
      test     = "StringEquals"
      variable = "aws:RequestedRegion"
      values   = [var.region]
    }
  }
  statement {
    sid       = "DemoDataOnly"
    actions   = ["s3:GetObject", "s3:GetObjectVersion", "s3:PutObject", "s3:ListBucket"]
    resources = ["arn:aws:s3:::pv-*-${local.account}-${var.region}", "arn:aws:s3:::pv-*-${local.account}-${var.region}/*"]
  }
  statement {
    sid       = "ReadReleaseOnly"
    actions   = ["s3:GetObject", "s3:GetObjectVersion"]
    resources = ["${module.artifact_bucket.arn}/release/*/*.jar"]
  }
}

resource "aws_iam_policy" "demo_boundary" {
  name   = "${var.name_prefix}-run-boundary"
  policy = data.aws_iam_policy_document.demo_boundary.json
}

data "aws_iam_policy_document" "worker" {
  statement {
    sid         = "IrelandOnly"
    effect      = "Deny"
    not_actions = ["iam:*", "sts:*"]
    resources   = ["*"]
    condition {
      test     = "StringNotEquals"
      variable = "aws:RequestedRegion"
      values   = [var.region]
    }
  }
  statement {
    sid       = "Identity"
    actions   = ["sts:GetCallerIdentity", "tag:GetResources"]
    resources = ["*"]
  }
  statement {
    sid       = "RunStateList"
    actions   = ["s3:ListBucket"]
    resources = [module.state_bucket.arn]
    condition {
      test     = "StringLikeIfExists"
      variable = "s3:prefix"
      values   = ["demo/${local.run_id}/*"]
    }
  }
  statement {
    sid       = "RunState"
    actions   = ["s3:GetObject", "s3:PutObject"]
    resources = ["${module.state_bucket.arn}/demo/${local.run_id}/terraform.tfstate"]
  }
  statement {
    sid       = "RunLock"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = ["${module.state_bucket.arn}/demo/${local.run_id}/terraform.tfstate.tflock"]
  }
  statement {
    sid     = "ReleaseAndRunInputs"
    actions = ["s3:GetObject", "s3:GetObjectVersion"]
    resources = ["${module.artifact_bucket.arn}/release/*", "${module.artifact_bucket.arn}/runs/${local.run_id}/run.tfvars.json",
    "${module.artifact_bucket.arn}/runs/${local.run_id}/bundle.tgz"]
  }
  statement {
    sid       = "DashboardReceipt"
    actions   = ["s3:PutObject"]
    resources = ["${module.artifact_bucket.arn}/runs/${local.run_id}/dashboard.json"]
  }
  statement {
    sid       = "ReleaseBucketMetadata"
    actions   = ["s3:GetBucketLocation"]
    resources = [module.artifact_bucket.arn]
  }
  statement {
    sid       = "RunBuckets"
    actions   = ["s3:*"]
    resources = [local.run_bucket, "${local.run_bucket}/*"]
  }
  statement {
    sid = "RunServices"
    actions = [
      "kinesis:*", "kinesisanalytics:*", "lambda:*", "scheduler:*",
      "logs:*", "cloudwatch:PutMetricAlarm", "cloudwatch:DeleteAlarms", "cloudwatch:DescribeAlarms",
      "cloudwatch:ListTagsForResource", "cloudwatch:TagResource", "cloudwatch:UntagResource",
    ]
    resources = [
      "arn:aws:kinesis:${var.region}:${local.account}:stream/${local.demo_prefix}-*",
      "arn:aws:kinesisanalytics:${var.region}:${local.account}:application/${local.demo_prefix}-*",
      "arn:aws:lambda:${var.region}:${local.account}:function:${local.demo_prefix}-*",
      "arn:aws:scheduler:${var.region}:${local.account}:schedule/default/${local.demo_prefix}-*",
      "arn:aws:logs:${var.region}:${local.account}:log-group:/pageview/${local.demo_prefix}/*",
      "arn:aws:logs:${var.region}:${local.account}:log-group:/aws/lambda/${local.demo_prefix}-*",
      "arn:aws:cloudwatch:${var.region}:${local.account}:alarm:${local.demo_prefix}-*",
    ]
  }
  statement {
    sid       = "ServiceListings"
    actions   = ["logs:DescribeLogGroups", "kinesisanalytics:ListApplications", "kinesis:ListStreams", "cloudwatch:DescribeAlarms", "cloudwatch:GetMetricStatistics"]
    resources = ["*"]
  }
  # API Gateway authorizes tag-on-create with POST. Only an existing API bearing this run's
  # resource tag may be modified. Never grant permission to retag an unrelated API.
  statement {
    sid       = "CreateTaggedDemoApi"
    actions   = ["apigateway:POST"]
    resources = ["arn:aws:apigateway:${var.region}::/apis"]
    condition {
      test     = "StringEquals"
      variable = "aws:RequestTag/RunId"
      values   = [local.run_id]
    }
  }
  statement {
    sid       = "ManageTaggedDemoApi"
    actions   = ["apigateway:GET", "apigateway:POST", "apigateway:PUT", "apigateway:PATCH", "apigateway:DELETE"]
    resources = ["arn:aws:apigateway:${var.region}::/apis/*", "arn:aws:apigateway:${var.region}::/tags/*"]
    condition {
      test     = "StringEquals"
      variable = "aws:ResourceTag/RunId"
      values   = [local.run_id]
    }
  }
  statement {
    sid       = "RunRolesWithBoundary"
    actions   = ["iam:CreateRole", "iam:PutRolePolicy"]
    resources = ["arn:aws:iam::${local.account}:role/${local.demo_prefix}-*"]
    condition {
      test     = "StringEquals"
      variable = "iam:PermissionsBoundary"
      values   = [aws_iam_policy.demo_boundary.arn]
    }
  }
  statement {
    sid = "RunRoles"
    actions = ["iam:GetRole", "iam:DeleteRole", "iam:GetRolePolicy", "iam:DeleteRolePolicy", "iam:ListRolePolicies",
      "iam:ListAttachedRolePolicies", "iam:ListInstanceProfilesForRole", "iam:TagRole", "iam:UntagRole",
    "iam:UpdateAssumeRolePolicy"]
    resources = ["arn:aws:iam::${local.account}:role/${local.demo_prefix}-*"]
  }
  statement {
    sid       = "PassRunRoles"
    actions   = ["iam:PassRole"]
    resources = ["arn:aws:iam::${local.account}:role/${local.demo_prefix}-*"]
    condition {
      test     = "StringEquals"
      variable = "iam:PassedToService"
      values   = ["kinesisanalytics.amazonaws.com", "lambda.amazonaws.com", "scheduler.amazonaws.com"]
    }
  }
  statement {
    sid    = "NeverWidenAccess"
    effect = "Deny"
    actions = ["iam:AttachRolePolicy", "iam:DeleteRolePermissionsBoundary", "iam:PutRolePermissionsBoundary",
    "iam:CreateUser", "iam:CreateAccessKey", "iam:CreatePolicyVersion", "iam:SetDefaultPolicyVersion"]
    resources = ["*"]
  }
}

resource "aws_iam_role_policy" "worker" {
  name   = "worker"
  role   = aws_iam_role.terraform.id
  policy = data.aws_iam_policy_document.worker.json
}

resource "aws_cloudwatch_log_group" "workers" {
  name              = "/pageview/${var.name_prefix}/workers"
  retention_in_days = 30
}

resource "aws_codebuild_project" "worker" {
  for_each               = local.workers
  name                   = "${var.name_prefix}-${each.key}"
  service_role           = aws_iam_role.worker.arn
  build_timeout          = each.value.timeout
  concurrent_build_limit = 1

  source {
    type      = "NO_SOURCE"
    buildspec = file("${path.module}/buildspec.yml")
  }

  artifacts {
    type = "NO_ARTIFACTS"
  }

  environment {
    type         = "ARM_CONTAINER"
    compute_type = "BUILD_GENERAL1_SMALL"
    image        = "aws/codebuild/amazonlinux-aarch64-standard:3.0"

    environment_variable {
      name  = "RUN_ROLE"
      value = aws_iam_role.terraform.arn
    }
    environment_variable {
      name  = "ACTION"
      value = each.key
    }
    environment_variable {
      name  = "STATE_BUCKET"
      value = module.state_bucket.name
    }
    environment_variable {
      name  = "ARTIFACT_BUCKET"
      value = module.artifact_bucket.name
    }
    environment_variable {
      name  = "EXPECTED_ACCOUNT_ID"
      value = local.account
    }
    environment_variable {
      name  = "TF_VERSION"
      value = var.terraform_version
    }
    environment_variable {
      name  = "TF_SHA256"
      value = var.terraform_sha256
    }
    environment_variable {
      name  = "TF_VAR_permissions_boundary_arn"
      value = aws_iam_policy.demo_boundary.arn
    }
    environment_variable {
      name  = "RUN_ID"
      value = "unset"
    }
  }

  logs_config {
    cloudwatch_logs {
      group_name = aws_cloudwatch_log_group.workers.name
    }
  }
}
