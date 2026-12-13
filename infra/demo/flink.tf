# Three Managed Flink applications at parallelism one, autoscaling off, system snapshots on.
# raw and aggregation start first; the generator depends on both so its first records are read from the start.

locals {
  apps = {
    raw = {
      jar = "pageview-raw-stream.jar"
      properties = merge(local.property_base, {
        "OUTPUT_URI"            = "s3://${local.data_bucket}/"
        "RAW_REFRESH_SECONDS"   = "15"
        "DEDUP_HORIZON_SECONDS" = "3600"
      })
      reads_stream  = true
      writes_stream = false
      s3_prefix     = "raw/"
    }
    agg = {
      jar = "pageview-postcode-agg-stream.jar"
      properties = merge(local.property_base, {
        "OUTPUT_URI"            = "s3://${local.data_bucket}/"
        "GRACE_SECONDS"         = tostring(var.grace_seconds)
        "FUTURE_SKEW_SECONDS"   = "60"
        "DEDUP_HORIZON_SECONDS" = "3600"
      })
      reads_stream  = true
      writes_stream = false
      s3_prefix     = "agg/"
    }
    gen = {
      jar = "pageview-generator-stream.jar"
      properties = merge(local.property_base, {
        "PROBE_GRACE_SECONDS" = tostring(var.grace_seconds)
        "TPS"                 = tostring(var.tps)
        "LATE_PERCENT"        = tostring(var.late_percent)
        "LATE_DELAY_MINUTES"  = tostring(var.late_delay_minutes)
        "DUPLICATE_PERCENT"   = tostring(var.duplicate_percent)
        "SEED"                = "1"
      })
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
      values   = ["arn:aws:kinesisanalytics:${var.region}:${local.account}:application/${local.prefix}-*"]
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
    resources = ["${local.artifact_arn}/${local.release_path}/${each.value.jar}"]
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
      sid       = "OwnOutputPrefix"
      actions   = ["s3:GetObject", "s3:PutObject"]
      resources = ["${module.storage.bucket_arn}/${each.value.s3_prefix}*"]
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
  retention_in_days = var.log_retention_days
}

resource "aws_cloudwatch_log_stream" "flink" {
  for_each       = local.apps
  name           = "application"
  log_group_name = aws_cloudwatch_log_group.flink[each.key].name
}

resource "aws_kinesisanalyticsv2_application" "consumer" {
  for_each               = { for k, v in local.apps : k => v if k != "gen" }
  name                   = "${local.prefix}-${each.key}"
  runtime_environment    = var.flink_runtime
  service_execution_role = aws_iam_role.flink[each.key].arn
  start_application      = true

  application_configuration {
    application_code_configuration {
      code_content_type = "ZIPFILE"
      code_content {
        s3_content_location {
          bucket_arn     = local.artifact_arn
          file_key       = "${local.release_path}/${each.value.jar}"
          object_version = lookup(var.artifact_versions, each.value.jar, null)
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
        checkpoint_interval           = 10000
        min_pause_between_checkpoints = 5000
      }
      monitoring_configuration {
        configuration_type = "CUSTOM"
        log_level          = "WARN"
        metrics_level      = "APPLICATION"
      }
      parallelism_configuration {
        configuration_type   = "CUSTOM"
        parallelism          = 1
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
  runtime_environment    = var.flink_runtime
  service_execution_role = aws_iam_role.flink["gen"].arn
  start_application      = true

  application_configuration {
    application_code_configuration {
      code_content_type = "ZIPFILE"
      code_content {
        s3_content_location {
          bucket_arn     = local.artifact_arn
          file_key       = "${local.release_path}/${local.apps.gen.jar}"
          object_version = lookup(var.artifact_versions, local.apps.gen.jar, null)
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
        checkpoint_interval           = 10000
        min_pause_between_checkpoints = 5000
      }
      monitoring_configuration {
        configuration_type = "CUSTOM"
        log_level          = "WARN"
        metrics_level      = "APPLICATION"
      }
      parallelism_configuration {
        configuration_type   = "CUSTOM"
        parallelism          = 1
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

  depends_on = [aws_iam_role_policy.flink, aws_kinesisanalyticsv2_application.consumer]
}
