variable "target" {
  description = "Deployment target: local (LocalStack on the laptop) or aws (personal AWS account)."
  type        = string

  validation {
    condition     = contains(["local", "aws"], var.target)
    error_message = "target must be \"local\" or \"aws\"."
  }
}

variable "region" {
  description = "AWS region. London by default."
  type        = string
  default     = "eu-west-2"
}

variable "stack_name" {
  description = "Prefix for every resource name in this stack."
  type        = string
  default     = "pageview-streaming"
}

variable "data_bucket_name" {
  description = "Name of the disposable data bucket holding raw/, agg/ and fixtures/."
  type        = string
  default     = "pageview-streaming-local"
}

variable "localstack_endpoint" {
  description = "LocalStack S3 endpoint, used only when target = local."
  type        = string
  default     = "http://localstack:4566"
}

variable "expected_account_id" {
  description = "AWS target only: the account this stack may be applied to. Empty disables the check."
  type        = string
  default     = ""
}

variable "expires_at" {
  description = "Optional ISO-8601 expiry recorded as a tag, used by the scheduled cleanup check on AWS."
  type        = string
  default     = ""
}
