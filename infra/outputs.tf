output "data_bucket" {
  value = module.storage.bucket_name
}

output "output_uri" {
  description = "Base URI for the local jobs and verifier."
  value       = "s3://${module.storage.bucket_name}/"
}
