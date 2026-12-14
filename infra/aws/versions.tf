terraform {
  required_version = ">= 1.10"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.75"
    }
  }

  backend "s3" {
    region               = "eu-west-1"
    key                  = "eu-west-1/terraform.tfstate"
    workspace_key_prefix = "eu-west-1/workspaces"
    encrypt              = true
    use_lockfile         = true
  }
}
