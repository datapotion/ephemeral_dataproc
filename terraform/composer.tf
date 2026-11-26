# Cloud Composer 3 (managed Airflow). First creation takes ~25 minutes.

resource "google_composer_environment" "this" {
  name   = "${local.name}-composer"
  region = var.region
  labels = local.labels

  config {
    environment_size = var.composer_environment_size

    software_config {
      image_version = var.composer_image_version

      airflow_config_overrides = {
        "core-dags_are_paused_at_creation" = "True"
        "scheduler-catchup_by_default"     = "False"
      }

      # Everything the DAG needs is injected here, so the DAG has no hard-coded
      # project-specific values and is identical across environments.
      env_variables = {
        PIPELINE_ENV                   = var.env
        PIPELINE_PROJECT_ID            = var.project_id
        PIPELINE_REGION                = var.region
        PIPELINE_BQ_LOCATION           = var.bq_location
        PIPELINE_RAW_BUCKET            = google_storage_bucket.buckets["raw"].name
        PIPELINE_CODE_BUCKET           = google_storage_bucket.buckets["code"].name
        PIPELINE_DP_STAGING_BUCKET     = google_storage_bucket.buckets["dataproc-staging"].name
        PIPELINE_DP_TEMP_BUCKET        = google_storage_bucket.buckets["dataproc-temp"].name
        PIPELINE_BQ_TEMP_BUCKET        = google_storage_bucket.buckets["bq-temp"].name
        PIPELINE_DP_SERVICE_ACCOUNT    = google_service_account.dataproc.email
        PIPELINE_DP_SUBNET             = data.google_compute_subnetwork.dataproc.self_link
        PIPELINE_DP_NETWORK_TAGS       = join(",", var.dataproc_network_tags)
        PIPELINE_DP_IMAGE_VERSION      = var.dataproc_image_version
        PIPELINE_DP_MASTER_TYPE        = var.dataproc_master_machine_type
        PIPELINE_DP_WORKER_TYPE        = var.dataproc_worker_machine_type
        PIPELINE_DP_PRIMARY_WORKERS    = tostring(var.dataproc_primary_workers)
        PIPELINE_DP_IDLE_TTL_SECONDS   = tostring(var.dataproc_idle_delete_ttl_seconds)
        PIPELINE_DP_MAX_AGE_SECONDS    = tostring(var.dataproc_max_age_seconds)
        PIPELINE_STAGING_DATASET       = google_bigquery_dataset.staging.dataset_id
        PIPELINE_CURATED_DATASET       = google_bigquery_dataset.curated.dataset_id
        PIPELINE_AUDIT_DATASET         = google_bigquery_dataset.audit.dataset_id
      }
    }

    workloads_config {
      scheduler {
        cpu        = 0.5
        memory_gb  = 2
        storage_gb = 1
        count      = 1
      }
      web_server {
        cpu        = 0.5
        memory_gb  = 2
        storage_gb = 1
      }
      worker {
        cpu        = 0.5
        memory_gb  = 2
        storage_gb = 1
        min_count  = 1
        max_count  = 3
      }
    }

    node_config {
      service_account = google_service_account.composer.email
    }
  }

  depends_on = [
    google_project_iam_member.composer_roles,
    google_service_account_iam_member.composer_agent_ext,
  ]
}

# ---------- Deploy the DAG into the environment's bucket ----------
locals {
  # dag_gcs_prefix looks like gs://<bucket>/dags
  composer_bucket = split("/", google_composer_environment.this.config[0].dag_gcs_prefix)[2]
}

resource "google_storage_bucket_object" "dag" {
  bucket  = local.composer_bucket
  name    = "dags/ephemeral_dataproc_sales.py"
  content = file("${path.module}/../dags/ephemeral_dataproc_sales.py")
}
