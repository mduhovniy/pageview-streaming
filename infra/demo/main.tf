locals {
  prefix = "pv-${var.run_id}"
  # Bucket names are global: include the account and region.
  data_bucket  = "${local.prefix}-${var.expected_account_id}-${var.region}"
  release_path = "release/${var.release_digest}"
  artifact_arn = "arn:aws:s3:::${var.artifact_bucket}"
  stream_name  = "${local.prefix}-pageviews"
  account      = var.expected_account_id
  property_base = {
    "STREAM_BACKEND"     = "kinesis"
    "KINESIS_STREAM_ARN" = aws_kinesis_stream.pageviews.arn
    "AWS_REGION"         = var.region
  }
  tags = {
    Project    = "pageview-streaming"
    RunId      = var.run_id
    ManagedBy  = "terraform"
    Disposable = "true"
    LiveWindow = var.teardown ? "teardown" : "${var.destroy_after_minutes}m"
  }
}

provider "aws" {
  region              = var.region
  allowed_account_ids = [var.expected_account_id]

  default_tags {
    tags = local.tags
  }
}

# The default stage must be created without tags. Its parent API keeps the run tags.
provider "aws" {
  alias               = "stage"
  region              = var.region
  allowed_account_ids = [var.expected_account_id]
}

module "storage" {
  source = "../modules/storage"

  bucket_name      = local.data_bucket
  enforce_tls      = true
  manage_lifecycle = true
}

resource "aws_kinesis_stream" "pageviews" {
  name             = local.stream_name
  shard_count      = 1
  retention_period = 24
  encryption_type  = "KMS"
  kms_key_id       = "alias/aws/kinesis"

  stream_mode_details {
    stream_mode = "PROVISIONED"
  }
}
