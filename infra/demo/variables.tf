variable "run_id" {
  description = "Controller-assigned run identifier. Part of every resource name and the state key."
  type        = string

  validation {
    condition     = can(regex("^[a-z0-9]{8,16}$", var.run_id))
    error_message = "run_id must be 8 to 16 lowercase letters or digits."
  }
}

variable "region" {
  description = "The demo runs in Ireland only. There is no fallback region."
  type        = string

  validation {
    condition     = var.region == "eu-west-1"
    error_message = "region must be eu-west-1."
  }
}

variable "expected_account_id" {
  description = "The personal account this run may touch. The provider refuses any other."
  type        = string

  validation {
    condition     = can(regex("^[0-9]{12}$", var.expected_account_id))
    error_message = "expected_account_id must be a 12-digit account id."
  }
}

variable "artifact_bucket" {
  description = "Private foundation bucket holding the release bundle."
  type        = string
}

variable "release_digest" {
  description = "SHA-256 of the reviewed release bundle; the jars live under release/<digest>/."
  type        = string

  validation {
    condition     = can(regex("^[0-9a-f]{64}$", var.release_digest))
    error_message = "release_digest must be a lowercase SHA-256 hex digest."
  }
}

variable "tps" {
  description = "Logical visits per second."
  type        = number
  default     = 1

  validation {
    condition     = var.tps >= 1 && var.tps <= 50 && floor(var.tps) == var.tps
    error_message = "tps must be a whole number from 1 to 50."
  }
}

variable "late_percent" {
  description = "Percentage of original visits held back, 0 to 100."
  type        = number
  default     = 0.1

  validation {
    condition     = var.late_percent >= 0 && var.late_percent <= 100 && floor(var.late_percent * 1000) == var.late_percent * 1000
    error_message = "late_percent must be 0 to 100 with at most three decimals."
  }
}

variable "late_delay_minutes" {
  description = "Whole-minute delay of held-back visits."
  type        = number
  default     = 2

  validation {
    condition     = var.late_delay_minutes >= 1 && var.late_delay_minutes <= 30 && floor(var.late_delay_minutes) == var.late_delay_minutes
    error_message = "late_delay_minutes must be a whole number from 1 to 30."
  }
}

variable "duplicate_percent" {
  description = "Percentage of original visits resent once with identical bytes and id, 0 to 100."
  type        = number
  default     = 0.1

  validation {
    condition     = var.duplicate_percent >= 0 && var.duplicate_percent <= 100 && floor(var.duplicate_percent * 1000) == var.duplicate_percent * 1000
    error_message = "duplicate_percent must be 0 to 100 with at most three decimals."
  }
}

variable "grace_seconds" {
  description = "Seconds added to each UTC minute end before the minute is published."
  type        = number
  default     = 5

  validation {
    condition     = var.grace_seconds >= 0 && var.grace_seconds <= 3600 && floor(var.grace_seconds) == var.grace_seconds
    error_message = "grace_seconds must be a whole number from 0 to 3600."
  }
}

variable "flink_runtime" {
  description = "Managed Flink runtime. The jobs are built against Flink 2.3."
  type        = string
  default     = "FLINK-2_3"
}

variable "alarm_topic_arn" {
  description = "Stable, same-account foundation topic, confirmed once outside the demo."
  type        = string
  validation {
    condition     = startswith(var.alarm_topic_arn, "arn:aws:sns:${var.region}:${var.expected_account_id}:")
    error_message = "The alarm topic must be in this account and region."
  }
}

variable "api_rate_limit" {
  description = "Steady requests per second for the public dashboard API."
  type        = number
  default     = 5
}

variable "api_burst_limit" {
  description = "Burst requests for the public dashboard API."
  type        = number
  default     = 10
}

variable "log_retention_days" {
  description = "Retention for the run's log groups. Cleanup deletes them with the run."
  type        = number
  default     = 1
}

variable "destroy_after_minutes" {
  description = "Whole minutes of live window after readiness before cleanup starts. Recorded as a tag; the controller enforces it."
  type        = number
  default     = 30

  validation {
    condition     = var.destroy_after_minutes >= 1 && var.destroy_after_minutes <= 60 && floor(var.destroy_after_minutes) == var.destroy_after_minutes
    error_message = "destroy_after_minutes must be a whole number from 1 to 60."
  }
}

variable "teardown" {
  description = "Verify once and clean up immediately. The controller ignores destroy_after_minutes then."
  type        = bool
  default     = false
}

variable "permissions_boundary_arn" {
  description = "Boundary the foundation requires on every role a run creates. Set by the worker."
  type        = string

  validation {
    condition     = can(regex("^arn:aws:iam::[0-9]{12}:policy/[A-Za-z0-9+=,.@_-]+$", var.permissions_boundary_arn))
    error_message = "permissions_boundary_arn must be an IAM policy ARN."
  }
}

variable "artifact_versions" {
  description = "Exact S3 versions read during hash verification. Cleanup may run without the binaries."
  type        = map(string)
  default     = {}
  validation {
    condition = length(var.artifact_versions) == 0 || (
      toset(keys(var.artifact_versions)) == toset(["pageview-generator-stream.jar", "pageview-raw-stream.jar", "pageview-postcode-agg-stream.jar", "pageview-monitoring-lambda.jar"]) &&
      alltrue([for v in values(var.artifact_versions) : length(v) > 0 && !contains(["null", "None"], v)])
    )
    error_message = "Pass the four verified S3 object versions together."
  }
}
