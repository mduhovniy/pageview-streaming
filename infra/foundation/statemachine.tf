# ---------------------------------------------------------------- run state machine (Standard)

data "aws_iam_policy_document" "states_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["states.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.account]
    }
  }
}

resource "aws_iam_role" "states" {
  name               = "${var.name_prefix}-states"
  assume_role_policy = data.aws_iam_policy_document.states_assume.json
}

data "aws_iam_policy_document" "states" {
  statement {
    sid       = "Controller"
    actions   = ["lambda:InvokeFunction"]
    resources = [aws_lambda_function.controller.arn]
  }
  statement {
    sid       = "Workers"
    actions   = ["codebuild:StartBuild", "codebuild:StopBuild", "codebuild:BatchGetBuilds"]
    resources = [for p in aws_codebuild_project.worker : p.arn]
  }
  statement {
    sid       = "SyncIntegration"
    actions   = ["events:PutTargets", "events:PutRule", "events:DescribeRule"]
    resources = ["arn:aws:events:${var.region}:${local.account}:rule/StepFunctionsGetEventForCodeBuildStartBuildRule"]
  }
  statement {
    sid = "ExecutionLogs"
    actions = ["logs:CreateLogDelivery", "logs:GetLogDelivery", "logs:UpdateLogDelivery", "logs:DeleteLogDelivery",
    "logs:ListLogDeliveries", "logs:PutResourcePolicy", "logs:DescribeResourcePolicies", "logs:DescribeLogGroups"]
    resources = ["*"]
  }
}

resource "aws_iam_role_policy" "states" {
  name   = "run"
  role   = aws_iam_role.states.id
  policy = data.aws_iam_policy_document.states.json
}

resource "aws_cloudwatch_log_group" "states" {
  name              = "/pageview/${var.name_prefix}/runs"
  retention_in_days = 30
}

resource "aws_sfn_state_machine" "run" {
  name       = "${var.name_prefix}-run"
  role_arn   = aws_iam_role.states.arn
  type       = "STANDARD"
  depends_on = [aws_iam_role_policy.states]
  definition = templatefile("${path.module}/statemachine.asl.json", {
    controller_arn  = aws_lambda_function.controller.arn
    apply_project   = aws_codebuild_project.worker["apply"].name
    destroy_project = aws_codebuild_project.worker["destroy"].name
  })

  logging_configuration {
    log_destination        = "${aws_cloudwatch_log_group.states.arn}:*"
    include_execution_data = false
    level                  = "ERROR"
  }
}

# ---------------------------------------------------------------- GitHub dispatch (OIDC)

data "aws_iam_policy_document" "dispatch_assume" {
  statement {
    actions = ["sts:AssumeRoleWithWebIdentity"]
    principals {
      type        = "Federated"
      identifiers = [data.aws_iam_openid_connect_provider.github.arn]
    }
    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:aud"
      values   = ["sts.amazonaws.com"]
    }
    # An environment changes the OIDC subject. Keep the ref and reusable job pinned as well.
    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:sub"
      values   = ["repo:mduhovniy@12655866/pageview-streaming@1494074536:environment:${var.github_environment}"]
    }
    dynamic "condition" {
      for_each = {
        repository_id       = "1494074536"
        repository_owner_id = "12655866"
        actor_id            = "12655866"
        ref                 = "refs/heads/main"
        environment         = var.github_environment
        workflow            = "Ireland demo"
      }
      content {
        test     = "StringEquals"
        variable = "token.actions.githubusercontent.com:${condition.key}"
        values   = [condition.value]
      }
    }
    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:job_workflow_ref"
      values = [
        "${var.github_repository}/.github/workflows/demo-dispatch.yml@refs/heads/main",
      ]
    }
  }
}

resource "aws_iam_role" "dispatch" {
  name                 = "${var.name_prefix}-dispatch"
  assume_role_policy   = data.aws_iam_policy_document.dispatch_assume.json
  max_session_duration = 3600
}

data "aws_iam_policy_document" "dispatch" {
  statement {
    sid       = "StartRun"
    actions   = ["states:StartExecution"]
    resources = [aws_sfn_state_machine.run.arn]
  }
  statement {
    sid       = "ReadRunStatus"
    actions   = ["states:DescribeExecution"]
    resources = ["arn:aws:states:${var.region}:${local.account}:execution:${aws_sfn_state_machine.run.name}:*"]
  }
  statement {
    sid       = "ReadReceipts"
    actions   = ["s3:GetObject"]
    resources = ["${module.artifact_bucket.arn}/runs/*/receipt.json", "${module.artifact_bucket.arn}/runs/*/ready.json"]
  }
}

resource "aws_iam_role_policy" "dispatch" {
  name   = "dispatch"
  role   = aws_iam_role.dispatch.id
  policy = data.aws_iam_policy_document.dispatch.json
}
