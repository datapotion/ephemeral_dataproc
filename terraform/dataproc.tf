# The Dataproc *cluster* is ephemeral: Airflow creates it per DAG run and deletes it
# afterwards (fixed size: 1 master + var.dataproc_primary_workers workers, no autoscaling).
# Terraform only owns the long-lived pieces the cluster relies on:
#   - VM service account + IAM         (iam.tf)
#   - staging / temp buckets           (gcs.tf)
# The VPC / subnet / firewall are managed outside Terraform; we only look up the subnet
# so `terraform plan` fails early if it doesn't exist.

data "google_compute_subnetwork" "dataproc" {
  name    = var.dataproc_subnetwork
  region  = var.region
  project = var.dataproc_subnetwork_project != "" ? var.dataproc_subnetwork_project : var.project_id
}

check "subnet_private_google_access" {
  assert {
    condition     = data.google_compute_subnetwork.dataproc.private_ip_google_access
    error_message = "Subnet ${var.dataproc_subnetwork} has Private Google Access disabled; internal-IP-only Dataproc nodes won't reach GCS/BigQuery."
  }
}
