variable "project_id" {
  description = "GCP project ID to deploy into."
  type        = string
}

variable "region" {
  description = "Region for Composer, Dataproc and GCS."
  type        = string
  default     = "us-central1"
}

variable "bq_location" {
  description = "BigQuery dataset location (must be compatible with the GCS region, e.g. US for us-central1)."
  type        = string
  default     = "US"
}

variable "env" {
  description = "Environment name, used in resource names and labels (dev, stg, prod)."
  type        = string
  default     = "dev"
}

variable "prefix" {
  description = "Short name prefix for all resources."
  type        = string
  default     = "sales"
}

# ---------- Network (pre-existing, managed outside this Terraform) ----------
variable "dataproc_subnetwork" {
  description = "Name of an existing subnet in var.region for the Dataproc nodes. Must have Private Google Access enabled."
  type        = string
}

variable "dataproc_subnetwork_project" {
  description = "Project that owns the subnet (set this for Shared VPC host projects). Empty = var.project_id."
  type        = string
  default     = ""
}

variable "dataproc_network_tags" {
  description = "Network tags put on Dataproc VMs; your firewall rules must allow all internal traffic between VMs with these tags."
  type        = list(string)
  default     = ["dataproc"]
}

# ---------- Composer ----------
variable "composer_image_version" {
  description = "Cloud Composer image version (alias or exact)."
  type        = string
  default     = "composer-3-airflow-2"
}

variable "composer_environment_size" {
  description = "ENVIRONMENT_SIZE_SMALL | ENVIRONMENT_SIZE_MEDIUM | ENVIRONMENT_SIZE_LARGE"
  type        = string
  default     = "ENVIRONMENT_SIZE_SMALL"
}

# ---------- Dataproc (ephemeral cluster shape, passed to the DAG) ----------
variable "dataproc_image_version" {
  type    = string
  default = "2.2-debian12"
}

variable "dataproc_master_machine_type" {
  type    = string
  default = "n2-standard-4"
}

variable "dataproc_worker_machine_type" {
  type    = string
  default = "n2-standard-4"
}

variable "dataproc_primary_workers" {
  description = "Fixed number of worker nodes in each ephemeral cluster."
  type        = number
  default     = 2
}

variable "dataproc_idle_delete_ttl_seconds" {
  description = "Safety net: cluster self-deletes after this idle time even if the DAG's delete task never runs."
  type        = number
  default     = 1800
}

variable "dataproc_max_age_seconds" {
  description = "Safety net: cluster self-deletes after this absolute age."
  type        = number
  default     = 14400
}

# ---------- Misc ----------
variable "deletion_protection" {
  description = "Protect BigQuery tables from accidental terraform destroy."
  type        = bool
  default     = false
}

variable "force_destroy_buckets" {
  description = "Allow terraform destroy to delete non-empty buckets (use true only in dev)."
  type        = bool
  default     = true
}

variable "labels" {
  type    = map(string)
  default = {}
}
