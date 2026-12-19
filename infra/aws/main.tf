locals {
  account     = var.expected_account_id
  region      = "eu-west-1"
  prefix      = "pv-eu1"
  data_bucket = "${local.prefix}-${local.account}-${local.region}"
  stream_name = "${local.prefix}-pageviews"
  lambda_jar  = "pageview-monitoring-lambda.jar"
  jar_files   = toset(concat([for app in values(local.apps) : app.jar], [local.lambda_jar]))
  property_base = {
    STREAM_BACKEND     = "kinesis"
    KINESIS_STREAM_ARN = aws_kinesis_stream.pageviews.arn
    AWS_REGION         = local.region
  }
}

provider "aws" {
  region              = local.region
  allowed_account_ids = [local.account]
  default_tags {
    tags = {
      Project   = "pageview-streaming"
      ManagedBy = "terraform"
    }
  }
}

# API Gateway creates its default stage without tags.
provider "aws" {
  alias               = "stage"
  region              = local.region
  allowed_account_ids = [local.account]
}

module "storage" {
  source      = "../modules/storage"
  bucket_name = local.data_bucket
}

# The workload bucket is unversioned. Consumers switch keys before S3 deletes the old JARs.
resource "aws_s3_object" "jar" {
  for_each = local.jar_files
  bucket   = module.storage.bucket_name
  key      = "artifacts/${var.deployment_id}/${each.key}"
  source   = "${path.root}/../../out/jars/${each.key}"

  lifecycle {
    create_before_destroy = true

    precondition {
      condition     = var.deployment_id != "0-0"
      error_message = "Set the run and attempt for a deployment. Only destroy can omit them."
    }
  }

  depends_on = [module.storage]
}

resource "aws_kinesis_stream" "pageviews" {
  name = local.stream_name
  # 3,000 records/s nominal write capacity, and one reader subtask per shard.
  shard_count      = 3
  retention_period = 24
  encryption_type  = "KMS"
  kms_key_id       = "alias/aws/kinesis"

  stream_mode_details {
    stream_mode = "PROVISIONED"
  }
}
