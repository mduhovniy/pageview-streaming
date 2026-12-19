locals {
  reader_parallelism = 3

  apps = {
    raw = {
      jar = "pageview-raw-stream.jar"
      properties = merge(local.property_base, {
        "OUTPUT_URI"            = "s3a://${local.data_bucket}/"
        "DEDUP_HORIZON_SECONDS" = "600"
      })
      # Fewer, larger Parquet parts: each checkpoint commits one part per open hour and partition.
      checkpoint_ms = 60000
      reads_stream  = true
      writes_stream = false
      s3_prefix     = "raw/"
    }
    agg = {
      jar = "pageview-postcode-agg-stream.jar"
      properties = merge(local.property_base, {
        "OUTPUT_URI"            = "s3a://${local.data_bucket}/"
        "GRACE_SECONDS"         = tostring(var.grace_seconds)
        "FUTURE_SKEW_SECONDS"   = "60"
        "DEDUP_HORIZON_SECONDS" = "600"
      })
      checkpoint_ms = 10000
      reads_stream  = true
      writes_stream = false
      s3_prefix     = "agg/"
    }
    gen = {
      jar = "pageview-generator-stream.jar"
      properties = merge(local.property_base, {
        "TPS"                = tostring(var.tps)
        "LATE_PERCENT"       = tostring(var.late_percent)
        "LATE_DELAY_MINUTES" = tostring(var.late_delay_minutes)
        "DUPLICATE_PERCENT"  = tostring(var.duplicate_percent)
        "SEED"               = "1"
      })
      checkpoint_ms = 10000
      reads_stream  = false
      writes_stream = true
      s3_prefix     = ""
    }
  }
}

data "aws_iam_policy_document" "flink_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["kinesisanalytics.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.account]
    }
    condition {
      test     = "ArnLike"
      variable = "aws:SourceArn"
      values   = ["arn:aws:kinesisanalytics:${local.region}:${local.account}:application/${local.prefix}-*"]
    }
  }
}

resource "aws_iam_role" "flink" {
  for_each             = local.apps
  name                 = "${local.prefix}-${each.key}"
  assume_role_policy   = data.aws_iam_policy_document.flink_assume.json
  permissions_boundary = var.permissions_boundary_arn
}

data "aws_iam_policy_document" "flink" {
  for_each = local.apps

  statement {
    sid       = "OwnArtifact"
    actions   = ["s3:GetObject", "s3:GetObjectVersion"]
    resources = ["${module.storage.bucket_arn}/artifacts/*/${each.value.jar}"]
  }

  statement {
    sid       = "OwnLogs"
    actions   = ["logs:PutLogEvents", "logs:DescribeLogStreams", "logs:DescribeLogGroups"]
    resources = ["${aws_cloudwatch_log_group.flink[each.key].arn}:*", aws_cloudwatch_log_group.flink[each.key].arn]
  }

  statement {
    sid       = "Metrics"
    actions   = ["cloudwatch:PutMetricData"]
    resources = ["*"]
    condition {
      test     = "StringEquals"
      variable = "cloudwatch:namespace"
      values   = ["AWS/KinesisAnalytics"]
    }
  }

  dynamic "statement" {
    for_each = each.value.reads_stream ? [1] : []
    content {
      sid = "ReadStream"
      actions = ["kinesis:DescribeStream", "kinesis:DescribeStreamSummary", "kinesis:ListShards",
      "kinesis:GetShardIterator", "kinesis:GetRecords"]
      resources = [aws_kinesis_stream.pageviews.arn]
    }
  }

  dynamic "statement" {
    for_each = each.value.writes_stream ? [1] : []
    content {
      sid       = "WriteStream"
      actions   = ["kinesis:DescribeStreamSummary", "kinesis:ListShards", "kinesis:PutRecords", "kinesis:PutRecord"]
      resources = [aws_kinesis_stream.pageviews.arn]
    }
  }

  dynamic "statement" {
    for_each = each.value.s3_prefix == "" ? [] : [1]
    content {
      sid = "OwnOutputPrefix"
      # FileSink writes multipart uploads, commits them on checkpoint and removes temporary recovery objects.
      actions = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload",
      "s3:ListMultipartUploadParts"]
      resources = ["${module.storage.bucket_arn}/${each.value.s3_prefix}*"]
    }
  }

  dynamic "statement" {
    for_each = each.value.s3_prefix == "" ? [] : [1]
    content {
      sid       = "ListMultipartUploads"
      actions   = ["s3:ListBucketMultipartUploads"]
      resources = [module.storage.bucket_arn]
    }
  }

  dynamic "statement" {
    for_each = each.value.s3_prefix == "" ? [] : [1]
    content {
      sid       = "ListOwnPrefix"
      actions   = ["s3:ListBucket"]
      resources = [module.storage.bucket_arn]
      condition {
        test     = "StringLikeIfExists"
        variable = "s3:prefix"
        values   = ["${each.value.s3_prefix}*"]
      }
    }
  }
}

resource "aws_iam_role_policy" "flink" {
  for_each = local.apps
  name     = "run"
  role     = aws_iam_role.flink[each.key].id
  policy   = data.aws_iam_policy_document.flink[each.key].json
}

resource "aws_cloudwatch_log_group" "flink" {
  for_each          = local.apps
  name              = "/pageview/${local.prefix}/${each.key}"
  retention_in_days = 1
}

resource "aws_cloudwatch_log_stream" "flink" {
  for_each       = local.apps
  name           = "application"
  log_group_name = aws_cloudwatch_log_group.flink[each.key].name
}

resource "aws_kinesisanalyticsv2_application" "consumer" {
  for_each               = { for k, v in local.apps : k => v if k != "gen" }
  name                   = "${local.prefix}-${each.key}"
  runtime_environment    = "FLINK-2_3"
  service_execution_role = aws_iam_role.flink[each.key].arn
  start_application      = true

  application_configuration {
    application_code_configuration {
      code_content_type = "ZIPFILE"
      code_content {
        s3_content_location {
          bucket_arn = module.storage.bucket_arn
          file_key   = aws_s3_object.jar[each.value.jar].key

        }
      }
    }

    environment_properties {
      property_group {
        property_group_id = "pageview"
        property_map      = each.value.properties
      }
    }

    flink_application_configuration {
      checkpoint_configuration {
        configuration_type            = "CUSTOM"
        checkpointing_enabled         = true
        checkpoint_interval           = each.value.checkpoint_ms
        min_pause_between_checkpoints = 5000
      }
      monitoring_configuration {
        configuration_type = "CUSTOM"
        log_level          = "WARN"
        metrics_level      = "APPLICATION"
      }
      # One subtask per shard.
      parallelism_configuration {
        configuration_type   = "CUSTOM"
        parallelism          = local.reader_parallelism
        parallelism_per_kpu  = 1
        auto_scaling_enabled = false
      }
    }

    application_snapshot_configuration {
      snapshots_enabled = true
    }

    run_configuration {
      application_restore_configuration {
        application_restore_type = "RESTORE_FROM_LATEST_SNAPSHOT"
      }
      flink_run_configuration {
        allow_non_restored_state = false
      }
    }
  }

  cloudwatch_logging_options {
    log_stream_arn = aws_cloudwatch_log_stream.flink[each.key].arn
  }

  depends_on = [aws_iam_role_policy.flink]
}

resource "aws_kinesisanalyticsv2_application" "generator" {
  name                   = "${local.prefix}-gen"
  runtime_environment    = "FLINK-2_3"
  service_execution_role = aws_iam_role.flink["gen"].arn
  start_application      = true

  application_configuration {
    application_code_configuration {
      code_content_type = "ZIPFILE"
      code_content {
        s3_content_location {
          bucket_arn = module.storage.bucket_arn
          file_key   = aws_s3_object.jar[local.apps.gen.jar].key

        }
      }
    }

    environment_properties {
      property_group {
        property_group_id = "pageview"
        property_map      = local.apps.gen.properties
      }
    }

    flink_application_configuration {
      checkpoint_configuration {
        configuration_type            = "CUSTOM"
        checkpointing_enabled         = true
        checkpoint_interval           = local.apps.gen.checkpoint_ms
        min_pause_between_checkpoints = 5000
      }
      monitoring_configuration {
        configuration_type = "CUSTOM"
        log_level          = "WARN"
        metrics_level      = "APPLICATION"
      }
      # Three producer subtasks, one per shard of capacity.
      parallelism_configuration {
        configuration_type   = "CUSTOM"
        parallelism          = 3
        parallelism_per_kpu  = 1
        auto_scaling_enabled = false
      }
    }

    application_snapshot_configuration {
      snapshots_enabled = true
    }

    run_configuration {
      application_restore_configuration {
        application_restore_type = "RESTORE_FROM_LATEST_SNAPSHOT"
      }
      flink_run_configuration {
        allow_non_restored_state = false
      }
    }
  }

  cloudwatch_logging_options {
    log_stream_arn = aws_cloudwatch_log_stream.flink["gen"].arn
  }

  # Start traffic once both readers, the monitor and its alarms exist.
  depends_on = [
    aws_iam_role_policy.flink,
    aws_kinesisanalyticsv2_application.consumer,
    aws_scheduler_schedule.monitor,
    aws_apigatewayv2_stage.dashboard,
    aws_apigatewayv2_route.dashboard,
    aws_lambda_permission.dashboard_api,
    aws_cloudwatch_metric_alarm.monitor_errors,
    aws_cloudwatch_metric_alarm.monitor_silent,
    aws_cloudwatch_metric_alarm.iterator_age,
    aws_cloudwatch_metric_alarm.minute_overdue,
    aws_cloudwatch_metric_alarm.application_down,
  ]
}
