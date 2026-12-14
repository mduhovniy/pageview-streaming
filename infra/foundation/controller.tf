# ---------------------------------------------------------------- run controller

data "archive_file" "controller" {
  type        = "zip"
  source_dir  = "${path.module}/.build/controller"
  output_path = "${path.module}/.build/controller.zip"

  lifecycle {
    precondition {
      condition = alltrue([for f in ["checks.py", "controller.py", "requirements.txt"] :
      try(filesha256("${path.module}/.build/controller/${f}"), "") == filesha256("${path.module}/controller/${f}")])
      error_message = "Run python3 -I controller/prepare.py in infra/foundation before planning."
    }
  }
}

resource "aws_cloudwatch_log_group" "controller" {
  name              = "/aws/lambda/${local.controller_name}"
  retention_in_days = 30
}

data "aws_iam_policy_document" "lambda_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["lambda.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "controller" {
  name               = "${var.name_prefix}-controller"
  assume_role_policy = data.aws_iam_policy_document.lambda_assume.json
}

data "aws_iam_policy_document" "controller" {
  statement {
    sid       = "LeaseAndRunRecords"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = ["${module.artifact_bucket.arn}/lease/active.json", "${module.artifact_bucket.arn}/runs/*"]
  }
  statement {
    sid       = "MissingLeaseIsAbsent"
    actions   = ["s3:ListBucket"]
    resources = [module.artifact_bucket.arn]
    condition {
      test     = "StringLikeIfExists"
      variable = "s3:prefix"
      values   = ["lease/*", "runs/*"]
    }
  }
  statement {
    sid       = "ApprovedReleaseManifest"
    actions   = ["s3:GetObject"]
    resources = ["${module.artifact_bucket.arn}/release/*/bundle.tgz"]
  }
  statement {
    sid       = "CheckAccountPlan"
    actions   = ["freetier:GetAccountPlanState"]
    resources = ["*"]
  }
  statement {
    sid       = "CheckTrialBudget"
    actions   = ["budgets:ViewBudget"]
    resources = ["arn:aws:budgets::${local.account}:budget/pageview-trial-90"]
  }
  statement {
    sid       = "CleanupOwner"
    actions   = ["states:DescribeExecution"]
    resources = [local.execution_arn]
  }
  statement {
    sid = "RegionalInventory"
    actions = ["kinesisanalytics:ListApplications", "kinesisanalytics:ListSnapshots", "kinesis:ListStreams",
    "logs:DescribeLogGroups", "lambda:ListFunctions", "scheduler:ListSchedules", "cloudwatch:DescribeAlarms", "tag:GetResources"]
    resources = ["*"]
    condition {
      test     = "StringEquals"
      variable = "aws:RequestedRegion"
      values   = [var.region]
    }
  }
  statement {
    sid       = "RoleInventory"
    actions   = ["iam:ListRoles"]
    resources = ["*"]
  }
  statement {
    sid       = "ApiInventory"
    actions   = ["apigateway:GET"]
    resources = ["arn:aws:apigateway:${var.region}::/apis"]
  }
  statement {
    sid       = "DataBucketInventory"
    actions   = ["s3:ListBucket"]
    resources = ["arn:aws:s3:::pv-*-${local.account}-${var.region}"]
  }
  statement {
    sid       = "CleanupGuard"
    actions   = ["scheduler:CreateSchedule", "scheduler:UpdateSchedule", "scheduler:DeleteSchedule", "scheduler:GetSchedule"]
    resources = ["arn:aws:scheduler:${var.region}:${local.account}:schedule/${aws_scheduler_schedule_group.guard.name}/cleanup-*"]
  }
  statement {
    sid       = "PassGuardRoleToScheduler"
    actions   = ["iam:PassRole"]
    resources = [aws_iam_role.guard.arn]
    condition {
      test     = "StringEquals"
      variable = "iam:PassedToService"
      values   = ["scheduler.amazonaws.com"]
    }
  }
  statement {
    sid       = "OwnLogs"
    actions   = ["logs:CreateLogStream", "logs:PutLogEvents"]
    resources = ["${aws_cloudwatch_log_group.controller.arn}:*"]
  }
}

resource "aws_iam_role_policy" "controller" {
  name   = "controller"
  role   = aws_iam_role.controller.id
  policy = data.aws_iam_policy_document.controller.json
}

resource "aws_lambda_function" "controller" {
  function_name    = local.controller_name
  role             = aws_iam_role.controller.arn
  runtime          = "python3.13"
  architectures    = ["arm64"]
  handler          = "controller.handler"
  filename         = data.archive_file.controller.output_path
  source_code_hash = data.archive_file.controller.output_base64sha256
  timeout          = 90
  memory_size      = 256

  environment {
    variables = {
      ARTIFACT_BUCKET     = module.artifact_bucket.name
      EXPECTED_ACCOUNT_ID = local.account
      DEMO_REGION         = var.region
      SCHEDULE_GROUP      = aws_scheduler_schedule_group.guard.name
      GUARD_ROLE_ARN      = aws_iam_role.guard.arn
      STATE_MACHINE_ARN   = local.machine_arn
      ALARM_TOPIC_ARN     = aws_sns_topic.alarms.arn
      APPROVED_DIGEST     = var.approved_release_digest
      CREDITS_VALID_UNTIL = var.credits_valid_until
    }
  }

  depends_on = [aws_iam_role_policy.controller, aws_cloudwatch_log_group.controller]
}

# ---------------------------------------------------------------- independent cleanup guard

resource "aws_scheduler_schedule_group" "guard" {
  name = var.name_prefix
}

data "aws_iam_policy_document" "scheduler_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["scheduler.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.account]
    }
  }
}

resource "aws_iam_role" "guard" {
  name               = "${var.name_prefix}-guard"
  assume_role_policy = data.aws_iam_policy_document.scheduler_assume.json
}

resource "aws_iam_role_policy" "guard" {
  name = "request-cleanup"
  role = aws_iam_role.guard.id
  policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Action = "states:StartExecution", Resource = local.machine_arn }]
  })
}
