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
  alarm_topic_arn     = "arn:aws:sns:eu-west-1:111122223333:pageview-demo-alarms"
  run_id              = "acdb1234acdb1234"
  region              = "eu-west-1"
  expected_account_id = "111122223333"
  artifact_bucket     = "pv-foundation-artifacts"
  release_digest      = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
  # Set by the worker from the foundation.
  permissions_boundary_arn = "arn:aws:iam::111122223333:policy/pageview-demo-run-boundary"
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
    condition = alltrue(concat([for r in aws_iam_role.flink : r.permissions_boundary == var.permissions_boundary_arn],
      [aws_iam_role.monitor.permissions_boundary, aws_iam_role.dashboard.permissions_boundary,
    aws_iam_role.monitor_schedule.permissions_boundary] == [var.permissions_boundary_arn, var.permissions_boundary_arn, var.permissions_boundary_arn] ? [true] : [false]))
    error_message = "every run role carries the foundation boundary"
  }
  assert {
    condition     = aws_cloudwatch_metric_alarm.monitor_errors.alarm_actions == toset([var.alarm_topic_arn])
    error_message = "use the confirmed foundation topic"
  }
  assert {
    condition     = !strcontains(jsonencode(output.applications), "111122223333") && !strcontains(output.dashboard_url, "111122223333")
    error_message = "outputs carry no account id"
  }
}

run "verified_objects_are_used_for_every_runtime" {
  command = plan
  variables {
    artifact_versions = {
      "pageview-generator-stream.jar"    = "generator-id"
      "pageview-raw-stream.jar"          = "raw-id"
      "pageview-postcode-agg-stream.jar" = "agg-id"
      "pageview-monitoring-lambda.jar"   = "lambda-id"
    }
    grace_seconds = 3600
  }
  assert {
    condition = (
      aws_lambda_function.monitor.s3_object_version == "lambda-id" &&
      aws_lambda_function.dashboard.s3_object_version == "lambda-id" &&
      aws_kinesisanalyticsv2_application.generator.application_configuration[0].application_code_configuration[0].code_content[0].s3_content_location[0].object_version == "generator-id" &&
      alltrue([for key, app in aws_kinesisanalyticsv2_application.consumer :
        app.application_configuration[0].application_code_configuration[0].code_content[0].s3_content_location[0].object_version == "${key}-id"
      ])
    )
    error_message = "the functions and three applications must use the exact verified object versions"
  }
  assert {
    condition     = one(aws_kinesisanalyticsv2_application.generator.application_configuration[0].environment_properties[0].property_group).property_map["PROBE_GRACE_SECONDS"] == "3600"
    error_message = "the probe must respect the aggregation deadline"
  }
}

run "partial_manifest_is_rejected" {
  command = plan
  variables {
    artifact_versions = { "pageview-generator-stream.jar" = "only-one" }
  }
  expect_failures = [var.artifact_versions]
}

run "another_region_is_rejected" {
  command = plan
  variables {
    region          = "eu-west-2"
    alarm_topic_arn = "arn:aws:sns:eu-west-2:111122223333:pageview-demo-alarms"
  }
  expect_failures = [var.region]
}

run "zero_minute_window_is_rejected" {
  command = plan
  variables {
    destroy_after_minutes = 0
  }
  expect_failures = [var.destroy_after_minutes]
}

run "window_over_an_hour_is_rejected" {
  command = plan
  variables {
    destroy_after_minutes = 61
  }
  expect_failures = [var.destroy_after_minutes]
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

run "malformed_run_id_is_rejected" {
  command = plan
  variables {
    run_id = "Run_1"
  }
  expect_failures = [var.run_id]
}
