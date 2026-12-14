# Durable, per-account foundation for the EU-1 demo. Kept in its own state, never part of a demo destroy plan.
# It does not manage the account budget, the existing CloudFormation trial stack or the GitHub OIDC provider;
# the provider is only looked up.

locals {
  controller_name = "${var.name_prefix}-controller"
  machine_arn     = "arn:aws:states:${var.region}:${var.expected_account_id}:stateMachine:${var.name_prefix}-run"
  execution_arn   = "arn:aws:states:${var.region}:${var.expected_account_id}:execution:${var.name_prefix}-run:*"
  account         = var.expected_account_id
  state_bucket    = "${var.name_prefix}-tfstate-${local.account}-${var.region}"
  artifact_bucket = "${var.name_prefix}-artifacts-${local.account}-${var.region}"
  tags = {
    Project   = "pageview-streaming"
    Component = "foundation"
    ManagedBy = "terraform"
  }
}

provider "aws" {
  region              = var.region
  allowed_account_ids = [var.expected_account_id]

  default_tags {
    tags = local.tags
  }
}

data "aws_iam_openid_connect_provider" "github" {
  url = "https://token.actions.githubusercontent.com"
}

# ---------------------------------------------------------------- private buckets

module "state_bucket" {
  source             = "./modules/private-bucket"
  name               = local.state_bucket
  versioned          = true
  noncurrent_days    = 30
  expiring_prefixes  = {}
  prevent_public_any = true
}

module "artifact_bucket" {
  source             = "./modules/private-bucket"
  name               = local.artifact_bucket
  versioned          = true
  noncurrent_days    = 7
  expiring_prefixes  = { "runs/" = 30 }
  prevent_public_any = true
}
