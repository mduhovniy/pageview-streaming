# The Compose root can only address the S3 emulator. Real runs use infra/demo.
provider "aws" {
  region                      = "eu-west-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_requesting_account_id  = true
  skip_metadata_api_check     = true
  skip_region_validation      = true
  s3_use_path_style           = true

  endpoints {
    s3 = "http://localstack:4566"
  }

  default_tags {
    tags = {
      Project    = "pageview-streaming"
      Target     = "local"
      ManagedBy  = "terraform"
      Disposable = "true"
    }
  }
}

module "storage" {
  source           = "./modules/storage"
  bucket_name      = "pageview-streaming-local"
  enforce_tls      = false
  manage_lifecycle = false
}
