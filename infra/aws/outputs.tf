output "dashboard_url" {
  description = "Public read-only dashboard. Keep the address out of build logs."
  sensitive   = true
  value       = aws_apigatewayv2_stage.dashboard.invoke_url
}

output "release" {
  description = "S3 objects expected after Terraform replaces the previous deployment."
  sensitive   = true
  value = {
    bucket = module.storage.bucket_name
    keys   = sort([for jar in aws_s3_object.jar : jar.key])
  }
}

output "applications" {
  value = local.app_names
}
