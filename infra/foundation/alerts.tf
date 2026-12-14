resource "aws_sns_topic" "alarms" {
  name = "${var.name_prefix}-alarms"
}

resource "aws_sns_topic_policy" "alarms" {
  arn = aws_sns_topic.alarms.arn
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid       = "CloudWatchAlarmsOnly"
      Effect    = "Allow"
      Principal = { Service = "cloudwatch.amazonaws.com" }
      Action    = "sns:Publish"
      Resource  = aws_sns_topic.alarms.arn
      Condition = {
        StringEquals = { "aws:SourceAccount" = local.account }
        ArnLike      = { "aws:SourceArn" = ["arn:aws:cloudwatch:${var.region}:${local.account}:alarm:pv-*", aws_cloudwatch_metric_alarm.run_failed.arn] }
      }
    }]
  })
}

resource "aws_sns_topic_subscription" "email" {
  count     = nonsensitive(var.alarm_email == "") ? 0 : 1
  topic_arn = aws_sns_topic.alarms.arn
  protocol  = "email"
  endpoint  = var.alarm_email
}


# This alarm survives a broken deployment and deletion of the run-specific alarms.
resource "aws_cloudwatch_metric_alarm" "run_failed" {
  alarm_name          = "${var.name_prefix}-execution-failed"
  alarm_description   = "EU-1 demo execution failed. Open the latest failed pageview-demo-run execution in Step Functions. Check the destroy worker, cleanup receipt and active lease before retrying. OK means no new failures in the last minute. It does not confirm cleanup."
  namespace           = "AWS/States"
  metric_name         = "ExecutionsFailed"
  dimensions          = { StateMachineArn = local.machine_arn }
  period              = 60
  statistic           = "Sum"
  evaluation_periods  = 1
  threshold           = 0
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = [aws_sns_topic.alarms.arn]
  ok_actions          = [aws_sns_topic.alarms.arn]
}
