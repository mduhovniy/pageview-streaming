# DuckDB monitor (S3 notifications under raw/ and agg/, plus a one-minute schedule), the read-only dashboard
# function behind a throttled HTTP API, and health alarms. Both functions run the tested Java package on arm64.

locals {
  lambda_key = "${local.release_path}/pageview-monitoring-lambda.jar"
  app_names = {
    generator   = aws_kinesisanalyticsv2_application.generator.name
    raw         = aws_kinesisanalyticsv2_application.consumer["raw"].name
    aggregation = aws_kinesisanalyticsv2_application.consumer["agg"].name
  }
}

variable "monitor_reserved_concurrency" {
  description = "Serializes monitor runs. Set to -1 on accounts whose concurrency quota cannot reserve any."
  type        = number
  default     = -1
}

data "aws_iam_policy_document" "lambda_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["lambda.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.account]
    }
  }
}

resource "aws_cloudwatch_log_group" "monitor" {
  name              = "/aws/lambda/${local.prefix}-monitor"
  retention_in_days = var.log_retention_days
}

resource "aws_cloudwatch_log_group" "dashboard" {
  name              = "/aws/lambda/${local.prefix}-dashboard"
  retention_in_days = var.log_retention_days
}

# ---------------------------------------------------------------- monitor

resource "aws_iam_role" "monitor" {
  name                 = "${local.prefix}-monitor"
  assume_role_policy   = data.aws_iam_policy_document.lambda_assume.json
  permissions_boundary = var.permissions_boundary_arn
}

data "aws_iam_policy_document" "monitor" {
  statement {
    sid       = "ReadOutputs"
    actions   = ["s3:GetObject"]
    resources = ["${module.storage.bucket_arn}/raw/*", "${module.storage.bucket_arn}/agg/*"]
  }
  statement {
    sid       = "PublishSnapshot"
    actions   = ["s3:GetObject", "s3:PutObject"]
    resources = ["${module.storage.bucket_arn}/monitor/latest.json"]
  }
  statement {
    # A missing key must read as absent, not as access denied.
    sid       = "ListOwnPrefixes"
    actions   = ["s3:ListBucket"]
    resources = [module.storage.bucket_arn]
    condition {
      test     = "StringLikeIfExists"
      variable = "s3:prefix"
      values   = ["raw/*", "agg/*", "monitor/latest.json"]
    }
  }
  statement {
    sid       = "ApplicationStatus"
    actions   = ["kinesisanalytics:DescribeApplication"]
    resources = [for n in values(local.app_names) : "arn:aws:kinesisanalytics:${var.region}:${local.account}:application/${n}"]
  }
  statement {
    sid       = "ReadLag"
    actions   = ["cloudwatch:GetMetricStatistics"]
    resources = ["*"]
  }
  statement {
    sid       = "OwnLogs"
    actions   = ["logs:CreateLogStream", "logs:PutLogEvents"]
    resources = ["${aws_cloudwatch_log_group.monitor.arn}:*"]
  }
}

resource "aws_iam_role_policy" "monitor" {
  name   = "run"
  role   = aws_iam_role.monitor.id
  policy = data.aws_iam_policy_document.monitor.json
}

resource "aws_lambda_function" "monitor" {
  function_name                  = "${local.prefix}-monitor"
  role                           = aws_iam_role.monitor.arn
  runtime                        = "java17"
  architectures                  = ["arm64"]
  handler                        = "io.pageview.monitoring.aws.MonitorHandler::handleRequest"
  s3_bucket                      = var.artifact_bucket
  s3_key                         = local.lambda_key
  s3_object_version              = lookup(var.artifact_versions, "pageview-monitoring-lambda.jar", null)
  memory_size                    = 1024
  timeout                        = 60
  reserved_concurrent_executions = var.monitor_reserved_concurrency

  ephemeral_storage {
    size = 1024
  }

  environment {
    variables = {
      OUTPUT_BUCKET         = module.storage.bucket_name
      GENERATOR_APPLICATION = local.app_names.generator
      RAW_APPLICATION       = local.app_names.raw
      STREAM_NAME           = aws_kinesis_stream.pageviews.name
      AGG_APPLICATION       = local.app_names.aggregation
      GRACE_SECONDS         = tostring(var.grace_seconds)
      LATE_DELAY_MINUTES    = tostring(var.late_delay_minutes)
      JAVA_TOOL_OPTIONS     = "-XX:+TieredCompilation -XX:TieredStopAtLevel=1"
    }
  }

  depends_on = [aws_iam_role_policy.monitor, aws_cloudwatch_log_group.monitor]
}

resource "aws_lambda_permission" "monitor_s3" {
  statement_id   = "S3Outputs"
  action         = "lambda:InvokeFunction"
  function_name  = aws_lambda_function.monitor.function_name
  principal      = "s3.amazonaws.com"
  source_arn     = module.storage.bucket_arn
  source_account = local.account
}

resource "aws_s3_bucket_notification" "outputs" {
  bucket = module.storage.bucket_name

  lambda_function {
    lambda_function_arn = aws_lambda_function.monitor.arn
    events              = ["s3:ObjectCreated:*"]
    filter_prefix       = "raw/"
  }

  lambda_function {
    lambda_function_arn = aws_lambda_function.monitor.arn
    events              = ["s3:ObjectCreated:*"]
    filter_prefix       = "agg/"
  }

  depends_on = [aws_lambda_permission.monitor_s3]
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

resource "aws_iam_role" "monitor_schedule" {
  name                 = "${local.prefix}-monitor-schedule"
  assume_role_policy   = data.aws_iam_policy_document.scheduler_assume.json
  permissions_boundary = var.permissions_boundary_arn
}

resource "aws_iam_role_policy" "monitor_schedule" {
  name = "invoke"
  role = aws_iam_role.monitor_schedule.id
  policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Action = "lambda:InvokeFunction", Resource = aws_lambda_function.monitor.arn }]
  })
}

# Catches quiet or missed intervals and polls job health even when no object changes.
resource "aws_scheduler_schedule" "monitor" {
  name                = "${local.prefix}-monitor"
  schedule_expression = "rate(1 minute)"

  flexible_time_window {
    mode = "OFF"
  }

  target {
    arn      = aws_lambda_function.monitor.arn
    role_arn = aws_iam_role.monitor_schedule.arn
    input    = jsonencode({ source = "schedule" })

    retry_policy {
      maximum_retry_attempts       = 0
      maximum_event_age_in_seconds = 60
    }
  }
}

# ---------------------------------------------------------------- public dashboard

resource "aws_iam_role" "dashboard" {
  name                 = "${local.prefix}-dashboard"
  assume_role_policy   = data.aws_iam_policy_document.lambda_assume.json
  permissions_boundary = var.permissions_boundary_arn
}

data "aws_iam_policy_document" "dashboard" {
  statement {
    sid       = "ReadSnapshotOnly"
    actions   = ["s3:GetObject"]
    resources = ["${module.storage.bucket_arn}/monitor/latest.json"]
  }
  statement {
    sid       = "MissingSnapshotIsAbsent"
    actions   = ["s3:ListBucket"]
    resources = [module.storage.bucket_arn]
    condition {
      test     = "StringEqualsIfExists"
      variable = "s3:prefix"
      values   = ["monitor/latest.json"]
    }
  }
  statement {
    sid       = "OwnLogs"
    actions   = ["logs:CreateLogStream", "logs:PutLogEvents"]
    resources = ["${aws_cloudwatch_log_group.dashboard.arn}:*"]
  }
}

resource "aws_iam_role_policy" "dashboard" {
  name   = "run"
  role   = aws_iam_role.dashboard.id
  policy = data.aws_iam_policy_document.dashboard.json
}

resource "aws_lambda_function" "dashboard" {
  function_name     = "${local.prefix}-dashboard"
  role              = aws_iam_role.dashboard.arn
  runtime           = "java17"
  architectures     = ["arm64"]
  handler           = "io.pageview.monitoring.aws.DashboardHandler::handleRequest"
  s3_bucket         = var.artifact_bucket
  s3_key            = local.lambda_key
  s3_object_version = lookup(var.artifact_versions, "pageview-monitoring-lambda.jar", null)
  memory_size       = 512
  timeout           = 5

  environment {
    variables = {
      OUTPUT_BUCKET     = module.storage.bucket_name
      JAVA_TOOL_OPTIONS = "-XX:+TieredCompilation -XX:TieredStopAtLevel=1"
    }
  }

  depends_on = [aws_iam_role_policy.dashboard, aws_cloudwatch_log_group.dashboard]
}

resource "aws_apigatewayv2_api" "dashboard" {
  name          = "${local.prefix}-dashboard"
  protocol_type = "HTTP"
}

resource "aws_apigatewayv2_integration" "dashboard" {
  api_id                 = aws_apigatewayv2_api.dashboard.id
  integration_type       = "AWS_PROXY"
  integration_uri        = aws_lambda_function.dashboard.invoke_arn
  payload_format_version = "2.0"
  timeout_milliseconds   = 6000
}

# Only these two routes exist. Anything else is answered by API Gateway with 404 and never reaches a function.
resource "aws_apigatewayv2_route" "dashboard" {
  for_each  = toset(["GET /", "GET /snapshot"])
  api_id    = aws_apigatewayv2_api.dashboard.id
  route_key = each.value
  target    = "integrations/${aws_apigatewayv2_integration.dashboard.id}"
}

resource "aws_apigatewayv2_stage" "dashboard" {
  provider    = aws.stage
  api_id      = aws_apigatewayv2_api.dashboard.id
  name        = "$default"
  auto_deploy = true

  default_route_settings {
    throttling_rate_limit  = var.api_rate_limit
    throttling_burst_limit = var.api_burst_limit
  }
}

resource "aws_lambda_permission" "dashboard_api" {
  for_each       = { root = "/", snapshot = "/snapshot" }
  statement_id   = "Api${title(each.key)}"
  action         = "lambda:InvokeFunction"
  function_name  = aws_lambda_function.dashboard.function_name
  principal      = "apigateway.amazonaws.com"
  source_arn     = "${aws_apigatewayv2_api.dashboard.execution_arn}/*/GET${each.value}"
  source_account = local.account
}

# ---------------------------------------------------------------- alarms

# A stopped application stops reporting its own metrics, so missing data counts as breaching.
resource "aws_cloudwatch_metric_alarm" "application_down" {
  for_each            = local.app_names
  alarm_name          = "${local.prefix}-${each.key}-down"
  alarm_description   = "EU-1 ${each.value} reported zero uptime or no sample for two minutes. Check the job and last checkpoint in Managed Flink. After recovery, confirm that checkpoints advance."
  namespace           = "AWS/KinesisAnalytics"
  metric_name         = "runningTime"
  dimensions          = { Application = each.value }
  statistic           = "Minimum"
  period              = 60
  evaluation_periods  = 2
  threshold           = 0
  comparison_operator = "LessThanOrEqualToThreshold"
  treat_missing_data  = "breaching"
  alarm_actions       = [var.alarm_topic_arn]
  ok_actions          = [var.alarm_topic_arn]
}

resource "aws_cloudwatch_metric_alarm" "monitor_errors" {
  alarm_name          = "${local.prefix}-monitor-errors"
  alarm_description   = "EU-1 ${local.prefix} had monitor errors in two of three minutes. Inspect its monitor Lambda logs and verify that the dashboard timestamp advances."
  namespace           = "AWS/Lambda"
  metric_name         = "Errors"
  dimensions          = { FunctionName = aws_lambda_function.monitor.function_name }
  statistic           = "Sum"
  period              = 60
  evaluation_periods  = 3
  datapoints_to_alarm = 2
  threshold           = 0
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = [var.alarm_topic_arn]
  ok_actions          = [var.alarm_topic_arn]
}

resource "aws_cloudwatch_metric_alarm" "iterator_age" {
  alarm_name          = "${local.prefix}-stream-iterator-age"
  alarm_description   = "EU-1 ${local.stream_name} reached more than two minutes of read lag in each of three minutes. Check the raw and aggregation jobs for restarts or backpressure."
  namespace           = "AWS/Kinesis"
  metric_name         = "GetRecords.IteratorAgeMilliseconds"
  dimensions          = { StreamName = aws_kinesis_stream.pageviews.name }
  statistic           = "Maximum"
  period              = 60
  evaluation_periods  = 3
  threshold           = 120000
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = [var.alarm_topic_arn]
  ok_actions          = [var.alarm_topic_arn]
}

resource "aws_cloudwatch_metric_alarm" "monitor_silent" {
  alarm_name          = "${local.prefix}-monitor-silent"
  alarm_description   = "EU-1 ${local.prefix} reported no monitor invocations for three minutes. Check the schedule and Lambda permissions, then confirm a fresh dashboard timestamp."
  namespace           = "AWS/Lambda"
  metric_name         = "Invocations"
  dimensions          = { FunctionName = aws_lambda_function.monitor.function_name }
  statistic           = "Sum"
  period              = 60
  evaluation_periods  = 3
  threshold           = 1
  comparison_operator = "LessThanThreshold"
  treat_missing_data  = "breaching"
  alarm_actions       = [var.alarm_topic_arn]
  ok_actions          = [var.alarm_topic_arn]
}

resource "aws_cloudwatch_metric_alarm" "minute_overdue" {
  alarm_name          = "${local.prefix}-minute-overdue"
  alarm_description   = "EU-1 ${local.prefix} had a minute more than two minutes overdue in two consecutive samples. Check generator progress, aggregation checkpoints and S3 writes."
  namespace           = "AWS/KinesisAnalytics"
  metric_name         = "MinuteOverdueMillis"
  dimensions          = { Application = local.app_names.aggregation }
  statistic           = "Maximum"
  period              = 60
  evaluation_periods  = 2
  threshold           = 120000
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = [var.alarm_topic_arn]
  ok_actions          = [var.alarm_topic_arn]
}
