variable "deployment_id" {
  description = "GitHub run and attempt for the artifact keys. Destroy does not need the previous build."
  type        = string
  default     = "0-0"
  validation {
    condition     = can(regex("^[0-9]+-[0-9]+$", var.deployment_id))
    error_message = "Expected a numeric run and attempt."
  }
}

variable "expected_account_id" {
  description = "Account allowed to host the stack."
  type        = string

  validation {
    condition     = can(regex("^[0-9]{12}$", var.expected_account_id))
    error_message = "expected_account_id must be a 12-digit account id."
  }
}

variable "tps" {
  description = "Logical visits per second, up to the 3,000 records per second three Kinesis shards accept."
  type        = number
  default     = 1

  validation {
    condition     = var.tps >= 1 && var.tps <= 3000 && floor(var.tps) == var.tps
    error_message = "tps must be a whole number from 1 to 3000."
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
  validation {
    condition     = var.tps * var.late_delay_minutes * 60 * (var.late_percent / 100) * (1 + var.duplicate_percent / 100) <= 20000
    error_message = "Reduce the rate, delay or anomaly percentages to keep expected pending records under 20,001."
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

variable "alarm_topic_arn" {
  description = "Existing confirmed notification destination."
  type        = string
  validation {
    condition     = startswith(var.alarm_topic_arn, "arn:aws:sns:eu-west-1:${var.expected_account_id}:")
    error_message = "Use a topic in the deployment account and region."
  }
}

variable "permissions_boundary_arn" {
  description = "Owner-managed permissions boundary required on every workload role."
  type        = string
  validation {
    condition     = startswith(var.permissions_boundary_arn, "arn:aws:iam::${var.expected_account_id}:policy/")
    error_message = "Use a permissions boundary in the deployment account."
  }
}
