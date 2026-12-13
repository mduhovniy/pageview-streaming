terraform {
  required_providers {
    aws = {
      source = "hashicorp/aws"
    }
  }
}

variable "bucket_name" {
  type = string
}

variable "manage_lifecycle" {
  description = "Create the noncurrent-version expiry rule (AWS only; LocalStack reports it back slowly)."
  type        = bool
  default     = true
}

variable "enforce_tls" {
  description = "Deny any request that is not made over TLS."
  type        = bool
  default     = true
}

resource "aws_s3_bucket" "data" {
  bucket = var.bucket_name
  # Disposable demo data. The destroy workflow empties only buckets tagged Disposable=true.
  force_destroy = true
}

resource "aws_s3_bucket_public_access_block" "data" {
  bucket                  = aws_s3_bucket.data.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "data" {
  bucket = aws_s3_bucket.data.id
  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "data" {
  bucket = aws_s3_bucket.data.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

# Versioning stays off: the raw hour object is replaced every 15 s and old versions would accumulate.
# If versioning is ever enabled, this rule expires the noncurrent copies quickly.
resource "aws_s3_bucket_lifecycle_configuration" "data" {
  count  = var.manage_lifecycle ? 1 : 0
  bucket = aws_s3_bucket.data.id

  rule {
    id     = "expire-noncurrent-snapshots"
    status = "Enabled"
    filter {}
    noncurrent_version_expiration {
      noncurrent_days = 1
    }
    abort_incomplete_multipart_upload {
      days_after_initiation = 1
    }
  }
}

data "aws_iam_policy_document" "tls_only" {
  statement {
    sid     = "DenyInsecureTransport"
    effect  = "Deny"
    actions = ["s3:*"]
    resources = [
      aws_s3_bucket.data.arn,
      "${aws_s3_bucket.data.arn}/*",
    ]
    principals {
      type        = "*"
      identifiers = ["*"]
    }
    condition {
      test     = "Bool"
      variable = "aws:SecureTransport"
      values   = ["false"]
    }
  }
}

resource "aws_s3_bucket_policy" "tls_only" {
  count  = var.enforce_tls ? 1 : 0
  bucket = aws_s3_bucket.data.id
  policy = data.aws_iam_policy_document.tls_only.json

  depends_on = [aws_s3_bucket_public_access_block.data]
}

output "bucket_name" {
  value = aws_s3_bucket.data.id
}

output "bucket_arn" {
  value = aws_s3_bucket.data.arn
}

output "public_access_block" {
  value = aws_s3_bucket_public_access_block.data
}
