# Offline checks with a mocked provider: no credentials, no AWS calls.
mock_provider "aws" {
  mock_data "aws_iam_policy_document" {
    defaults = {
      json = "{\"Version\":\"2012-10-17\",\"Statement\":[]}"
    }
  }
  mock_data "aws_iam_openid_connect_provider" {
    defaults = {
      arn = "arn:aws:iam::111122223333:oidc-provider/token.actions.githubusercontent.com"
    }
  }
  mock_resource "aws_sns_topic" {
    defaults = { arn = "arn:aws:sns:eu-west-1:111122223333:pageview-demo-alarms" }
  }
  mock_resource "aws_s3_bucket" {
    defaults = {
      arn = "arn:aws:s3:::pageview-demo-test"
    }
  }
  mock_resource "aws_iam_role" {
    defaults = {
      arn = "arn:aws:iam::111122223333:role/pageview-demo-test"
    }
  }
  mock_resource "aws_iam_policy" {
    defaults = {
      arn = "arn:aws:iam::111122223333:policy/pageview-demo-run-boundary"
    }
  }
  mock_resource "aws_cloudwatch_log_group" {
    defaults = {
      arn = "arn:aws:logs:eu-west-1:111122223333:log-group:pageview-demo-test"
    }
  }
  mock_resource "aws_lambda_function" {
    defaults = {
      arn = "arn:aws:lambda:eu-west-1:111122223333:function:pageview-demo-controller"
    }
  }
  mock_resource "aws_codebuild_project" {
    defaults = {
      arn = "arn:aws:codebuild:eu-west-1:111122223333:project/pageview-demo-worker"
    }
  }
  mock_resource "aws_sfn_state_machine" {
    defaults = {
      arn = "arn:aws:states:eu-west-1:111122223333:stateMachine:pageview-demo-run"
    }
  }
}

variables {
  region              = "eu-west-1"
  expected_account_id = "111122223333"
  terraform_sha256    = "0000000000000000000000000000000000000000000000000000000000000000"
}

run "foundation_is_private_and_fixed" {
  command = apply

  assert {
    condition = alltrue([for b in [module.state_bucket.public_access_block, module.artifact_bucket.public_access_block] :
    b.block_public_acls && b.block_public_policy && b.ignore_public_acls && b.restrict_public_buckets])
    error_message = "no public buckets"
  }
  assert {
    condition     = aws_codebuild_project.worker["apply"].source[0].type == "NO_SOURCE" && aws_codebuild_project.worker["destroy"].source[0].type == "NO_SOURCE"
    error_message = "workers run the fixed buildspec, never caller-supplied source"
  }
  assert {
    condition     = aws_codebuild_project.worker["apply"].concurrent_build_limit == 1
    error_message = "one apply at a time"
  }
  assert {
    condition     = aws_sfn_state_machine.run.type == "STANDARD"
    error_message = "Standard workflow, so the live wait is free and durable"
  }
  assert {
    condition     = strcontains(aws_sfn_state_machine.run.definition, "\"ArmGuard\"") && strcontains(aws_sfn_state_machine.run.definition, "\"LiveWindow\"")
    error_message = "the backup cleanup is armed before apply and the wait happens in AWS"
  }
  assert {
    condition     = aws_lambda_function.controller.environment[0].variables["DEMO_REGION"] == "eu-west-1"
    error_message = "the controller only runs EU-1 demos"
  }
  assert {
    condition = (
      jsondecode(aws_sfn_state_machine.run.definition).States.VerifyInventory.Retry[0].ErrorEquals[0] == "Blocked" &&
      jsondecode(aws_sfn_state_machine.run.definition).States.VerifyInventory.Retry[0].MaxAttempts >= 10 &&
      jsondecode(aws_sfn_state_machine.run.definition).States.VerifyInventory.Catch[0].Next == "CleanupFailed"
    )
    error_message = "allow time for stale tags to clear and keep the lease if verification fails"
  }
}

run "starts_disabled_until_review" {
  command = apply
  assert {
    condition = (
      aws_lambda_function.controller.environment[0].variables["APPROVED_DIGEST"] == "" &&
      aws_lambda_function.controller.environment[0].variables["CREDITS_VALID_UNTIL"] == "1970-01-01T00:00:00Z" &&
      length(aws_sns_topic_subscription.email) == 0
    )
    error_message = "foundation defaults cannot start a demo or send an unsolicited message"
  }
  assert {
    condition = (
      aws_codebuild_project.worker["destroy"].concurrent_build_limit == 1 &&
      aws_codebuild_project.worker["destroy"].service_role == aws_iam_role.worker.arn &&
      aws_cloudwatch_metric_alarm.run_failed.alarm_actions == toset([aws_sns_topic.alarms.arn])
    )
    error_message = "a single cleanup worker must be supervised by a durable alarm"
  }
}

run "another_region_is_rejected" {
  command = plan
  variables {
    region = "us-east-1"
  }
  expect_failures = [var.region]
}

run "bad_account_is_rejected" {
  command = plan
  variables {
    expected_account_id = "12345"
  }
  expect_failures = [var.expected_account_id]
}
