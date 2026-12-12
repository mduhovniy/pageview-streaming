output "data_bucket" {
  value = module.storage.bucket_name
}

output "output_uri" {
  description = "Value for OUTPUT_URI in the generator, both jobs and the verifier."
  value       = "s3://${module.storage.bucket_name}/"
}

output "target" {
  value = var.target
}
