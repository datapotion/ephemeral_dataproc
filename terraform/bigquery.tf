# ============================================================
# Datasets
#   staging : Spark output, one partition per run_date (short retention)
#   curated : modelled fact + aggregates, populated by stored procedures
#   audit   : pipeline run log
# ============================================================

resource "google_bigquery_dataset" "staging" {
  dataset_id                 = local.staging_dataset
  location                   = var.bq_location
  description                = "Staging area written by ephemeral Dataproc jobs."
  labels                     = local.labels
  delete_contents_on_destroy = !var.deletion_protection
  depends_on                 = [google_project_service.services]
}

resource "google_bigquery_dataset" "curated" {
  dataset_id                 = local.curated_dataset
  location                   = var.bq_location
  description                = "Curated sales model and stored procedures."
  labels                     = local.labels
  delete_contents_on_destroy = !var.deletion_protection
  depends_on                 = [google_project_service.services]
}

resource "google_bigquery_dataset" "audit" {
  dataset_id                 = local.audit_dataset
  location                   = var.bq_location
  description                = "Pipeline run audit log."
  labels                     = local.labels
  delete_contents_on_destroy = !var.deletion_protection
  depends_on                 = [google_project_service.services]
}

# ============================================================
# Tables
# ============================================================

resource "google_bigquery_table" "sales_stg" {
  dataset_id          = google_bigquery_dataset.staging.dataset_id
  table_id            = "sales_stg"
  description         = "Cleansed sales rows from Spark, partitioned by pipeline run_date."
  deletion_protection = var.deletion_protection
  labels              = local.labels
  schema              = file("${path.module}/schemas/sales_stg.json")

  time_partitioning {
    type          = "DAY"
    field         = "run_date"
    expiration_ms = 14 * 24 * 60 * 60 * 1000 # 14 days
  }
}

resource "google_bigquery_table" "fact_sales" {
  dataset_id          = google_bigquery_dataset.curated.dataset_id
  table_id            = "fact_sales"
  description         = "Sales fact, one row per order_id (SCD1 upsert via sp_merge_sales)."
  deletion_protection = var.deletion_protection
  labels              = local.labels
  schema              = file("${path.module}/schemas/fact_sales.json")
  clustering          = ["country", "customer_id"]

  time_partitioning {
    type  = "DAY"
    field = "order_date"
  }
}

resource "google_bigquery_table" "daily_sales_summary" {
  dataset_id          = google_bigquery_dataset.curated.dataset_id
  table_id            = "daily_sales_summary"
  description         = "Daily revenue by country, rebuilt for affected dates by sp_build_daily_summary."
  deletion_protection = var.deletion_protection
  labels              = local.labels
  schema              = file("${path.module}/schemas/daily_sales_summary.json")
  clustering          = ["country"]

  time_partitioning {
    type  = "DAY"
    field = "sales_date"
  }
}

resource "google_bigquery_table" "pipeline_runs" {
  dataset_id          = google_bigquery_dataset.audit.dataset_id
  table_id            = "pipeline_runs"
  description         = "One row per pipeline status event."
  deletion_protection = var.deletion_protection
  labels              = local.labels
  schema              = file("${path.module}/schemas/pipeline_runs.json")

  time_partitioning {
    type  = "DAY"
    field = "event_ts"
  }
}

# ============================================================
# Stored procedures
# ============================================================

locals {
  sql_vars = {
    project = var.project_id
    staging = google_bigquery_dataset.staging.dataset_id
    curated = google_bigquery_dataset.curated.dataset_id
    audit   = google_bigquery_dataset.audit.dataset_id
  }

  procedures = {
    sp_merge_sales = {
      dataset     = google_bigquery_dataset.curated.dataset_id
      description = "Upsert one run_date of staging into fact_sales."
      args        = [{ name = "p_run_date", type = "DATE" }]
    }
    sp_dq_checks = {
      dataset     = google_bigquery_dataset.curated.dataset_id
      description = "Data quality assertions; raises an error (fails the task) on violation."
      args        = [{ name = "p_run_date", type = "DATE" }]
    }
    sp_build_daily_summary = {
      dataset     = google_bigquery_dataset.curated.dataset_id
      description = "Rebuild daily_sales_summary for order dates touched by run_date."
      args        = [{ name = "p_run_date", type = "DATE" }]
    }
    sp_log_run = {
      dataset     = google_bigquery_dataset.audit.dataset_id
      description = "Append a pipeline status event to audit.pipeline_runs."
      args = [
        { name = "p_dag_id", type = "STRING" },
        { name = "p_run_id", type = "STRING" },
        { name = "p_logical_date", type = "DATE" },
        { name = "p_status", type = "STRING" },
        { name = "p_message", type = "STRING" },
      ]
    }
  }
}

resource "google_bigquery_routine" "procedures" {
  for_each = local.procedures

  dataset_id      = each.value.dataset
  routine_id      = each.key
  routine_type    = "PROCEDURE"
  language        = "SQL"
  description     = each.value.description
  definition_body = templatefile("${path.module}/sql/procedures/${each.key}.sql", local.sql_vars)

  dynamic "arguments" {
    for_each = each.value.args
    content {
      name      = arguments.value.name
      data_type = jsonencode({ typeKind = arguments.value.type })
    }
  }

  depends_on = [
    google_bigquery_table.sales_stg,
    google_bigquery_table.fact_sales,
    google_bigquery_table.daily_sales_summary,
    google_bigquery_table.pipeline_runs,
  ]
}
