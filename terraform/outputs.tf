output "composer_airflow_uri" {
  value = google_composer_environment.this.config[0].airflow_uri
}

output "composer_dag_bucket" {
  value = local.composer_bucket
}

output "raw_bucket" {
  value = google_storage_bucket.buckets["raw"].name
}

output "code_bucket" {
  value = google_storage_bucket.buckets["code"].name
}

output "dataproc_service_account" {
  value = google_service_account.dataproc.email
}

output "composer_service_account" {
  value = google_service_account.composer.email
}

output "bigquery_datasets" {
  value = {
    staging = google_bigquery_dataset.staging.dataset_id
    curated = google_bigquery_dataset.curated.dataset_id
    audit   = google_bigquery_dataset.audit.dataset_id
  }
}
