variable "region" {
  description = "Ireland only. No fallback region."
  type        = string

  validation {
    condition     = var.region == "eu-west-1"
    error_message = "region must be eu-west-1."
  }
}

variable "expected_account_id" {
  description = "The personal account. The provider refuses any other."
  type        = string

  validation {
    condition     = can(regex("^[0-9]{12}$", var.expected_account_id))
    error_message = "expected_account_id must be a 12-digit account id."
  }
}

variable "github_repository" {
  description = "owner/name allowed to dispatch demos."
  type        = string
  default     = "mduhovniy/pageview-streaming"
  validation {
    condition     = var.github_repository == "mduhovniy/pageview-streaming"
    error_message = "A repository move requires review of the immutable OIDC claims."
  }
}

variable "github_environment" {
  description = "Protected GitHub environment whose approved jobs may start a run."
  type        = string
  default     = "aws-demo"
}

variable "terraform_version" {
  description = "Terraform used by the workers. Must match the repository pin."
  type        = string
  default     = "1.17.3"
  validation {
    condition     = var.terraform_version == "1.17.3"
    error_message = "Verify the checksum and lock files before changing Terraform versions."
  }
}

variable "terraform_sha256" {
  default     = "f776c79bfd8ab9c2ddef36a2a2c27b8b44f9cd0ab56f7e6ce1e39e5884a985db"
  description = "SHA-256 of terraform_<version>_linux_arm64.zip from the HashiCorp release checksums."
  type        = string

  validation {
    condition     = can(regex("^[0-9a-f]{64}$", var.terraform_sha256))
    error_message = "terraform_sha256 must be a SHA-256 hex digest."
  }
}

variable "name_prefix" {
  description = "Prefix of every foundation resource."
  type        = string
  default     = "pageview-demo"
}

variable "approved_release_digest" {
  description = "Verified release SHA-256, empty to disable new starts while retaining cleanup."
  type        = string
  default     = ""
  validation {
    condition     = var.approved_release_digest == "" || can(regex("^[0-9a-f]{64}$", var.approved_release_digest))
    error_message = "Use the full release digest or leave starts disabled."
  }
}

variable "credits_valid_until" {
  description = "Owner-verified UTC credit expiry. Starts fail closed until confirmed."
  type        = string
  default     = "1970-01-01T00:00:00Z"
  validation {
    condition     = can(formatdate("YYYY", var.credits_valid_until)) && can(regex("^....-..-..T..:..:..Z$", var.credits_valid_until))
    error_message = "Use UTC with whole seconds."
  }
}

variable "alarm_email" {
  description = "Optional, confirmed once for all runs. Pass privately during foundation setup."
  type        = string
  default     = ""
  sensitive   = true
}
