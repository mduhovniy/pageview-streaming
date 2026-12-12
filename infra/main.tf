locals {
  # Derived once. Everything AWS-only is gated on this flag.
  use_managed_services = var.target == "aws"
  is_local             = var.target == "local"

  tags = merge(
    {
      Project   = var.stack_name
      Target    = var.target
      ManagedBy = "terraform"
      # Destroy policy may empty only buckets carrying this tag.
      Disposable = "true"
    },
    var.expires_at == "" ? {} : { ExpiresAt = var.expires_at }
  )
}

provider "aws" {
  region = var.region

  # Local target: dummy credentials, explicit LocalStack endpoint, path-style S3 and no account lookups.
  # AWS target: credentials come from the OIDC deployment role; emulator endpoints are rejected below.
  access_key                  = local.is_local ? "test" : null
  secret_key                  = local.is_local ? "test" : null
  skip_credentials_validation = local.is_local
  skip_requesting_account_id  = local.is_local
  skip_metadata_api_check     = local.is_local
  skip_region_validation      = local.is_local
  s3_use_path_style           = local.is_local
  allowed_account_ids         = local.use_managed_services && var.expected_account_id != "" ? [var.expected_account_id] : null

  endpoints {
    s3 = local.is_local ? var.localstack_endpoint : null
  }

  default_tags {
    tags = local.tags
  }
}

module "storage" {
  source = "./modules/storage"

  bucket_name = var.data_bucket_name
  # Bucket policies that require TLS are enforced on AWS; LocalStack is plain HTTP on the Compose network.
  enforce_tls      = local.use_managed_services
  manage_lifecycle = local.use_managed_services
}

# AWS-only modules (VPC, MSK Serverless, two Managed Flink applications, Fargate generator, IAM,
# CloudWatch dashboards and alarms) are added in the AWS parity stage, each gated with
# count = local.use_managed_services ? 1 : 0.
