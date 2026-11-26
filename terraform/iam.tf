# ============================================================
# Service accounts
#   composer-sa : runs Airflow; creates/deletes clusters, submits jobs, calls BQ procs
#   dataproc-sa : identity of the ephemeral cluster VMs (Spark reads GCS, writes BQ)
# ============================================================

resource "google_service_account" "composer" {
  account_id   = "${local.name}-composer"
  display_name = "Composer (Airflow) SA - ${local.name}"
  depends_on   = [google_project_service.services]
}

resource "google_service_account" "dataproc" {
  account_id   = "${local.name}-dataproc"
  display_name = "Dataproc cluster VM SA - ${local.name}"
  depends_on   = [google_project_service.services]
}

# ---------- Composer SA: project roles ----------
resource "google_project_iam_member" "composer_roles" {
  for_each = toset([
    "roles/composer.worker",
    "roles/dataproc.editor",
    "roles/bigquery.jobUser",
  ])
  project = var.project_id
  role    = each.value
  member  = "serviceAccount:${google_service_account.composer.email}"
}

# Composer SA must be able to "act as" the Dataproc VM SA when creating clusters.
resource "google_service_account_iam_member" "composer_actas_dataproc" {
  service_account_id = google_service_account.dataproc.name
  role               = "roles/iam.serviceAccountUser"
  member             = "serviceAccount:${google_service_account.composer.email}"
}

# Composer service agent needs this on a user-managed environment SA.
resource "google_service_account_iam_member" "composer_agent_ext" {
  service_account_id = google_service_account.composer.name
  role               = "roles/composer.ServiceAgentV2Ext"
  member             = "serviceAccount:service-${data.google_project.this.number}@cloudcomposer-accounts.iam.gserviceaccount.com"
  depends_on         = [google_project_service.services]
}

# ---------- Dataproc SA: project roles ----------
resource "google_project_iam_member" "dataproc_roles" {
  for_each = toset([
    "roles/dataproc.worker",
    "roles/bigquery.jobUser",
    "roles/bigquery.readSessionUser",
  ])
  project = var.project_id
  role    = each.value
  member  = "serviceAccount:${google_service_account.dataproc.email}"
}

# ---------- Bucket-level access ----------
locals {
  bucket_bindings = {
    composer_raw_viewer  = { bucket = "raw", sa = "composer", role = "roles/storage.objectViewer" }
    composer_code_viewer = { bucket = "code", sa = "composer", role = "roles/storage.objectViewer" }
    dp_raw_viewer        = { bucket = "raw", sa = "dataproc", role = "roles/storage.objectViewer" }
    dp_code_viewer       = { bucket = "code", sa = "dataproc", role = "roles/storage.objectViewer" }
    dp_staging_admin     = { bucket = "dataproc-staging", sa = "dataproc", role = "roles/storage.objectAdmin" }
    dp_temp_admin        = { bucket = "dataproc-temp", sa = "dataproc", role = "roles/storage.objectAdmin" }
    dp_bqtemp_admin      = { bucket = "bq-temp", sa = "dataproc", role = "roles/storage.objectAdmin" }
    # Airflow reads driver output from the staging bucket to stream job logs.
    composer_staging_viewer = { bucket = "dataproc-staging", sa = "composer", role = "roles/storage.objectViewer" }
  }
  sa_emails = {
    composer = google_service_account.composer.email
    dataproc = google_service_account.dataproc.email
  }
}

resource "google_storage_bucket_iam_member" "bindings" {
  for_each = local.bucket_bindings
  bucket   = google_storage_bucket.buckets[each.value.bucket].name
  role     = each.value.role
  member   = "serviceAccount:${local.sa_emails[each.value.sa]}"
}

# ---------- Dataset-level access ----------
resource "google_bigquery_dataset_iam_member" "dataproc_staging_editor" {
  dataset_id = google_bigquery_dataset.staging.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.dataproc.email}"
}

resource "google_bigquery_dataset_iam_member" "composer_editor" {
  for_each = {
    staging = google_bigquery_dataset.staging.dataset_id
    curated = google_bigquery_dataset.curated.dataset_id
    audit   = google_bigquery_dataset.audit.dataset_id
  }
  dataset_id = each.value
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.composer.email}"
}
