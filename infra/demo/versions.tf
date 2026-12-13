terraform {
  required_version = ">= 1.10"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.75"
    }
  }

  # Per-run state: the apply worker passes bucket and key demo/<run-id>/terraform.tfstate with -backend-config.
  backend "s3" {}
}
