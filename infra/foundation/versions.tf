terraform {
  required_version = ">= 1.10"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.75"
    }
    archive = {
      source  = "hashicorp/archive"
      version = "~> 2.7"
    }
  }

  # Bootstrapped once with local state, then migrated into the state bucket it creates (key foundation/terraform.tfstate).
  backend "s3" {}
}
