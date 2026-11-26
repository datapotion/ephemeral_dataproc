locals {
  name = "${var.prefix}-${var.env}"

  labels = merge({
    app        = var.prefix
    env        = var.env
    managed_by = "terraform"
  }, var.labels)

  # BigQuery dataset ids cannot contain dashes.
  ds_suffix       = replace(var.env, "-", "_")
  staging_dataset = "${var.prefix}_staging_${local.ds_suffix}"
  curated_dataset = "${var.prefix}_curated_${local.ds_suffix}"
  audit_dataset   = "${var.prefix}_audit_${local.ds_suffix}"

  services = [
    "compute.googleapis.com",
    "iam.googleapis.com",
    "storage.googleapis.com",
    "dataproc.googleapis.com",
    "composer.googleapis.com",
    "bigquery.googleapis.com",
    "bigquerystorage.googleapis.com",
    "logging.googleapis.com",
    "monitoring.googleapis.com",
  ]
}

resource "google_project_service" "services" {
  for_each           = toset(local.services)
  project            = var.project_id
  service            = each.value
  disable_on_destroy = false
}
