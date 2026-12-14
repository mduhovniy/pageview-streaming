# Offline checks with a mocked provider: no credentials, no AWS calls.
mock_provider "aws" {
  mock_data "aws_iam_policy_document" {
    defaults = {
      json = "{\"Version\":\"2012-10-17\",\"Statement\":[]}"
    }
  }
  mock_resource "aws_s3_bucket" {
    defaults = {
      arn = "arn:aws:s3:::pv-test"
    }
  }
  mock_resource "aws_kinesis_stream" {
    defaults = {
      arn = "arn:aws:kinesis:eu-west-1:111122223333:stream/pv-test"
    }
  }
  mock_resource "aws_iam_role" {
    defaults = {
      arn = "arn:aws:iam::111122223333:role/pv-test"
    }
  }
  mock_resource "aws_cloudwatch_log_group" {
    defaults = {
      arn = "arn:aws:logs:eu-west-1:111122223333:log-group:pv-test"
    }
  }
  mock_resource "aws_cloudwatch_log_stream" {
    defaults = {
      arn = "arn:aws:logs:eu-west-1:111122223333:log-group:pv-test:log-stream:application"
    }
  }
  mock_resource "aws_lambda_function" {
    defaults = {
      arn        = "arn:aws:lambda:eu-west-1:111122223333:function:pv-test"
      invoke_arn = "arn:aws:apigateway:eu-west-1:lambda:path/2015-03-31/functions/pv-test/invocations"
    }
  }
  mock_resource "aws_apigatewayv2_api" {
    defaults = {
      id            = "a1b2c3d4e5"
      execution_arn = "arn:aws:execute-api:eu-west-1:111122223333:a1b2c3d4e5"
    }
  }
}

mock_provider "aws" {
  alias = "stage"
  mock_resource "aws_apigatewayv2_stage" {
    defaults = {
      invoke_url = "https://a1b2c3d4e5.execute-api.eu-west-1.amazonaws.com/"
    }
  }
}

variables {
  alarm_topic_arn          = "arn:aws:sns:eu-west-1:111122223333:pageview-alarms"
  expected_account_id      = "111122223333"
  permissions_boundary_arn = "arn:aws:iam::111122223333:policy/pageview-boundary"
  deployment_id            = "120-1"
}

run "defaults_build_the_documented_stack" {
  command = apply

  assert {
    condition     = aws_kinesis_stream.pageviews.shard_count == 1 && aws_kinesis_stream.pageviews.retention_period == 24
    error_message = "one shard with 24 h retention"
  }
  assert {
    condition     = length(aws_kinesisanalyticsv2_application.consumer) == 2
    error_message = "raw and aggregation applications"
  }
  assert {
    condition = alltrue([
      for config in [
        for app in concat(values(aws_kinesisanalyticsv2_application.consumer), [aws_kinesisanalyticsv2_application.generator]) :
        app.application_configuration[0].flink_application_configuration[0]
      ] :
      config.parallelism_configuration[0].configuration_type == "CUSTOM" &&
      config.parallelism_configuration[0].parallelism == 1 &&
      config.parallelism_configuration[0].parallelism_per_kpu == 1 &&
      !config.parallelism_configuration[0].auto_scaling_enabled &&
      config.checkpoint_configuration[0].configuration_type == "CUSTOM" &&
      config.checkpoint_configuration[0].checkpointing_enabled &&
      config.checkpoint_configuration[0].checkpoint_interval == 10000 &&
      config.checkpoint_configuration[0].min_pause_between_checkpoints == 5000
    ])
    error_message = "All three jobs need one slot, no autoscaling and 10 s checkpoints with a 5 s minimum pause."
  }
  assert {
    condition     = one(aws_kinesisanalyticsv2_application.generator.application_configuration[0].environment_properties[0].property_group).property_map["TPS"] == "1"
    error_message = "generator gets the default rate"
  }
  assert {
    condition     = one(aws_kinesisanalyticsv2_application.consumer["agg"].application_configuration[0].environment_properties[0].property_group).property_map["GRACE_SECONDS"] == "5"
    error_message = "aggregation gets the default grace"
  }
  assert {
    condition = alltrue([for a in aws_kinesisanalyticsv2_application.consumer :
    !contains(keys(one(a.application_configuration[0].environment_properties[0].property_group).property_map), "KAFKA_BOOTSTRAP_SERVERS")])
    error_message = "no Kafka settings on the Kinesis profile"
  }
  assert {
    condition     = toset([for r in aws_apigatewayv2_route.dashboard : r.route_key]) == toset(["GET /", "GET /snapshot"])
    error_message = "exactly the two read-only routes"
  }
  assert {
    condition = (
      aws_apigatewayv2_stage.dashboard.invoke_url == "https://a1b2c3d4e5.execute-api.eu-west-1.amazonaws.com/" &&
      length(coalesce(aws_apigatewayv2_stage.dashboard.tags, {})) == 0
    )
    error_message = "create the default stage with the dedicated provider and no tag request"
  }
  assert {
    condition     = aws_apigatewayv2_stage.dashboard.default_route_settings[0].throttling_rate_limit <= 10
    error_message = "the public API is throttled"
  }
  assert {
    condition = (module.storage.public_access_block.block_public_acls && module.storage.public_access_block.block_public_policy &&
    module.storage.public_access_block.ignore_public_acls && module.storage.public_access_block.restrict_public_buckets)
    error_message = "the data bucket blocks all public access"
  }
  assert {
    condition = alltrue([for role in concat(values(aws_iam_role.flink), [
      aws_iam_role.monitor, aws_iam_role.dashboard, aws_iam_role.monitor_schedule,
    ]) : role.permissions_boundary == var.permissions_boundary_arn])
    error_message = "Every workload role requires the account boundary."
  }
  assert {
    condition     = aws_cloudwatch_metric_alarm.monitor_errors.alarm_actions == toset([var.alarm_topic_arn])
    error_message = "Use the confirmed topic."
  }
  assert {
    condition     = alltrue([for app in concat(values(aws_kinesisanalyticsv2_application.consumer), [aws_kinesisanalyticsv2_application.generator]) : app.start_application])
    error_message = "All three applications start as part of the deployment."
  }
  assert {
    condition = length(aws_s3_object.jar) == 4 && alltrue([
      for name, jar in aws_s3_object.jar : jar.key == "artifacts/120-1/${name}" && jar.bucket == module.storage.bucket_name
    ])
    error_message = "Only the three jobs and the shared monitoring package go into the workload bucket."
  }
}

run "redeploy_replaces_binaries_in_place" {
  command = apply
  variables {
    deployment_id      = "124-2"
    grace_seconds      = 75
    tps                = 4
    late_percent       = 12
    late_delay_minutes = 3
    duplicate_percent  = 7
  }
  assert {
    condition = (
      aws_lambda_function.monitor.s3_key == "artifacts/124-2/pageview-monitoring-lambda.jar" &&
      aws_lambda_function.dashboard.s3_key == aws_lambda_function.monitor.s3_key &&
      alltrue([for name, app in merge(aws_kinesisanalyticsv2_application.consumer, { gen = aws_kinesisanalyticsv2_application.generator }) :
        app.name == "pv-eu1-${name}" &&
        app.application_configuration[0].application_code_configuration[0].code_content[0].s3_content_location[0].file_key == "artifacts/124-2/${local.apps[name].jar}"
      ])
    )
    error_message = "All runtimes must switch keys together and keep stable application names."
  }

  assert {
    condition = (
      output.release.bucket == run.defaults_build_the_documented_stack.release.bucket &&
      output.release.keys == sort([for name in local.jar_files : "artifacts/124-2/${name}"]) &&
      length(setintersection(output.release.keys, run.defaults_build_the_documented_stack.release.keys)) == 0
    )
    error_message = "A redeploy must replace every JAR under a new prefix in the same workload bucket."
  }
  assert {
    condition = (alltrue([for key, value in {
      TPS = "4", LATE_PERCENT = "12", DUPLICATE_PERCENT = "7", LATE_DELAY_MINUTES = "3", PROBE_GRACE_SECONDS = "75"
      } : one(aws_kinesisanalyticsv2_application.generator.application_configuration[0].environment_properties[0].property_group).property_map[key] == value]) &&
    one(aws_kinesisanalyticsv2_application.consumer["agg"].application_configuration[0].environment_properties[0].property_group).property_map["GRACE_SECONDS"] == "75")
    error_message = "Traffic controls must reach the generator and the grace period must match aggregation."
  }
}

run "destroy_placeholder_cannot_publish_a_release" {
  command = plan

  variables {
    deployment_id = "0-0"
  }

  expect_failures = [aws_s3_object.jar]
}

run "cross_account_boundary_is_rejected" {
  command = plan
  variables {
    permissions_boundary_arn = "arn:aws:iam::444455556666:policy/other"
  }
  expect_failures = [var.permissions_boundary_arn]
}

run "excessive_pending_records_are_rejected" {
  command = plan
  variables {
    tps                = 50
    late_percent       = 100
    late_delay_minutes = 10
  }
  expect_failures = [var.late_delay_minutes]
}

run "fractional_rate_is_rejected" {
  command = plan
  variables {
    tps = 1.5
  }
  expect_failures = [var.tps]
}

run "percent_with_four_decimals_is_rejected" {
  command = plan
  variables {
    late_percent = 0.0001
  }
  expect_failures = [var.late_percent]
}

run "malformed_deployment_id_is_rejected" {
  command = plan
  variables {
    deployment_id = "../escape"
  }
  expect_failures = [var.deployment_id]
}
