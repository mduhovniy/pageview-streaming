output "dashboard_url" {
  description = "Public read-only dashboard."
  value       = aws_apigatewayv2_stage.dashboard.invoke_url
}

output "applications" {
  value = local.app_names
}
