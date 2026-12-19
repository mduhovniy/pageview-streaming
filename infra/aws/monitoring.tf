locals {
  app_names = {
    generator   = "${local.prefix}-gen"
    raw         = "${local.prefix}-raw"
    aggregation = "${local.prefix}-agg"
  }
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
  retention_in_days = 1
}

resource "aws_cloudwatch_log_group" "dashboard" {
  name              = "/aws/lambda/${local.prefix}-dashboard"
  retention_in_days = 1
}

# monitor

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
    # The public snapshot, plus the private part-count cache and refresh status only this function reads.
    sid     = "MonitorState"
    actions = ["s3:GetObject", "s3:PutObject"]
    resources = ["${module.storage.bucket_arn}/monitor/latest.json", "${module.storage.bucket_arn}/monitor/part-counts.json",
    "${module.storage.bucket_arn}/monitor/status.json"]
  }
  statement {
    # A missing key must read as absent, not as access denied.
    sid       = "ListOwnPrefixes"
    actions   = ["s3:ListBucket"]
    resources = [module.storage.bucket_arn]
    condition {
      test     = "StringLikeIfExists"
      variable = "s3:prefix"
      values   = ["raw/*", "agg/*", "monitor/latest.json", "monitor/part-counts.json", "monitor/status.json"]
    }
  }
  statement {
    sid       = "ApplicationStatus"
    actions   = ["kinesisanalytics:DescribeApplication"]
    resources = [for n in values(local.app_names) : "arn:aws:kinesisanalytics:${local.region}:${local.account}:application/${n}"]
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
  function_name = "${local.prefix}-monitor"
  role          = aws_iam_role.monitor.arn
  runtime       = "java17"
  architectures = ["arm64"]
  handler       = "io.pageview.monitoring.aws.MonitorHandler::handleRequest"
  s3_bucket     = module.storage.bucket_name
  s3_key        = aws_s3_object.jar[local.lambda_jar].key
  # Downloads stay within MAX_FETCH_BYTES and MAX_FETCH_SECONDS per run; one part at a time on local disk.
  memory_size = 2048
  timeout     = 60

  ephemeral_storage {
    size = 1024
  }

  environment {
    variables = {
      OUTPUT_BUCKET          = module.storage.bucket_name
      GENERATOR_APPLICATION  = local.app_names.generator
      RAW_APPLICATION        = local.app_names.raw
      STREAM_NAME            = aws_kinesis_stream.pageviews.name
      AGG_APPLICATION        = local.app_names.aggregation
      AGG_PARALLELISM        = tostring(local.reader_parallelism)
      GRACE_SECONDS          = tostring(var.grace_seconds)
      LATE_DELAY_MINUTES     = tostring(var.late_delay_minutes)
      RAW_CHECKPOINT_SECONDS = tostring(local.apps.raw.checkpoint_ms / 1000)
      MAX_FETCH_BYTES        = "268435456"
      MAX_FETCH_SECONDS      = "30"
      JAVA_TOOL_OPTIONS      = "-XX:+TieredCompilation -XX:TieredStopAtLevel=1"
    }
  }

  depends_on = [aws_iam_role_policy.monitor, aws_cloudwatch_log_group.monitor]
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

# The only routine refresh trigger. Each run reads only parts it has not cached yet.
resource "aws_scheduler_schedule" "monitor" {
  name                = "${local.prefix}-monitor"
  depends_on          = [aws_iam_role_policy.monitor_schedule]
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

# public dashboard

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
  function_name = "${local.prefix}-dashboard"
  role          = aws_iam_role.dashboard.arn
  runtime       = "java17"
  architectures = ["arm64"]
  handler       = "io.pageview.monitoring.aws.DashboardHandler::handleRequest"
  s3_bucket     = module.storage.bucket_name
  s3_key        = aws_s3_object.jar[local.lambda_jar].key
  memory_size   = 512
  timeout       = 5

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
    throttling_rate_limit  = 5
    throttling_burst_limit = 10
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

# alarms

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

# How far closing the oldest open minute is overdue after grace, counted only while the stream receives
# records: an idle stream closes no minutes and is not an incident. Near zero for any healthy grace.
resource "aws_cloudwatch_metric_alarm" "minute_overdue" {
  alarm_name          = "${local.prefix}-minute-overdue"
  alarm_description   = "EU-1 ${local.prefix} received records but a minute stayed open more than two minutes after its end plus grace, in two consecutive samples. Check every shard for traffic, aggregation checkpoints and S3 writes."
  evaluation_periods  = 2
  threshold           = 120000
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = [var.alarm_topic_arn]
  ok_actions          = [var.alarm_topic_arn]

  metric_query {
    id          = "overdue"
    expression  = "IF(incoming > 0, minute, 0)"
    label       = "Minute close overdue while records arrive"
    return_data = true
  }

  metric_query {
    id = "minute"
    metric {
      namespace   = "AWS/KinesisAnalytics"
      metric_name = "MinuteOverdueMillis"
      dimensions  = { Application = local.app_names.aggregation }
      stat        = "Maximum"
      period      = 60
    }
  }

  metric_query {
    id = "incoming"
    metric {
      namespace   = "AWS/Kinesis"
      metric_name = "IncomingRecords"
      dimensions  = { StreamName = aws_kinesis_stream.pageviews.name }
      stat        = "Sum"
      period      = 60
    }
  }
}
