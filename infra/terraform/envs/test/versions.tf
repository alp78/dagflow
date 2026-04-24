terraform {
  required_version = ">= 1.8.0"

  backend "gcs" {
    bucket = "dagflow-terraform-state"
    prefix = "env/test"
  }

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 6.0"
    }
  }
}
