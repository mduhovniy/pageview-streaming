# Nonsecret outputs only: no account id, recipient or credentials.

output "dashboard_url" {
  description = "Public read-only dashboard for the live window."
  value       = aws_apigatewayv2_stage.dashboard.invoke_url
}

output "applications" {
  value = local.app_names
}

output "data_bucket" {
  value = module.storage.bucket_name
}

output "stream_name" {
  value = aws_kinesis_stream.pageviews.name
}
