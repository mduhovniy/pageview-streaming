# Configure these as GitHub environment variables (not secrets): they are identifiers, not credentials.

output "dispatch_role_arn" {
  value = aws_iam_role.dispatch.arn
}

output "state_machine_arn" {
  value = aws_sfn_state_machine.run.arn
}

output "artifact_bucket" {
  value = module.artifact_bucket.name
}

output "state_bucket" {
  value = module.state_bucket.name
}
