terraform {
  required_version = ">= 1.5.0"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 6.0"
    }
  }

  # Recommended: keep state in GCS. Create the bucket once, then uncomment.
  # backend "gcs" {
  #   bucket = "<your-tf-state-bucket>"
  #   prefix = "dataproc-pipeline"
  # }
}

provider "google" {
  project = var.project_id
  region  = var.region
}

data "google_project" "this" {
  project_id = var.project_id
}
