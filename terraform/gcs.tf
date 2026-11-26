locals {
  buckets = {
    raw = {
      name        = "${var.project_id}-${local.name}-raw"
      versioning  = false
      delete_days = 0 # keep landing data
    }
    code = {
      name        = "${var.project_id}-${local.name}-code"
      versioning  = true
      delete_days = 0
    }
    dataproc-staging = {
      name        = "${var.project_id}-${local.name}-dp-staging"
      versioning  = false
      delete_days = 30 # job driver output / logs
    }
    dataproc-temp = {
      name        = "${var.project_id}-${local.name}-dp-temp"
      versioning  = false
      delete_days = 7
    }
    bq-temp = {
      name        = "${var.project_id}-${local.name}-bq-temp"
      versioning  = false
      delete_days = 1 # spark-bigquery connector indirect-write scratch
    }
  }
}

resource "google_storage_bucket" "buckets" {
  for_each = local.buckets

  name                        = each.value.name
  location                    = var.region
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = var.force_destroy_buckets
  labels                      = merge(local.labels, { purpose = each.key })

  versioning {
    enabled = each.value.versioning
  }

  dynamic "lifecycle_rule" {
    for_each = each.value.delete_days > 0 ? [1] : []
    content {
      action { type = "Delete" }
      condition { age = each.value.delete_days }
    }
  }

  depends_on = [google_project_service.services]
}

# ---------- Code artifacts ----------
resource "google_storage_bucket_object" "pyspark_transform_sales" {
  bucket  = google_storage_bucket.buckets["code"].name
  name    = "jobs/transform_sales.py"
  content = file("${path.module}/../jobs/pyspark/transform_sales.py")
}
