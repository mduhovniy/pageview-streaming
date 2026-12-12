terraform {
  required_version = ">= 1.10"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.75"
    }
  }
  # The backend is chosen by launch.sh, which writes backend_override.tf for the selected target
  # in an isolated working directory before `terraform init`.
}
