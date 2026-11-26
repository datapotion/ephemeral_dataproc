# Ephemeral Dataproc pipeline on Cloud Composer

A daily batch pipeline where **Cloud Composer 3 (managed Airflow)** spins up a
**Dataproc cluster per run**, runs a PySpark job, tears the cluster down, and
finishes the modelling in **BigQuery stored procedures**. All infrastructure is
Terraform.

```
GCS raw (sales/dt=YYYY-MM-DD/*.csv)
   │  wait_for_input (sensor, reschedule mode)
   ▼
audit.sp_log_run('STARTED')
   ▼
create_cluster  ──►  run_spark_transform  ──►  delete_cluster   (trigger_rule=ALL_DONE)
                          │  writes staging.sales_stg$YYYYMMDD (partition overwrite)
                          ▼
              curated.sp_merge_sales      MERGE staging → fact_sales (idempotent)
                          ▼
              curated.sp_dq_checks        ASSERTs → fails task on bad data
                          ▼
              curated.sp_build_daily_summary   rebuild affected dates (transaction)
                          ▼
              audit.sp_log_run('SUCCEEDED')

on any failure: audit.sp_log_run('FAILED') + `watcher` marks the run failed
```

## Layout

| Path | What |
|---|---|
| `terraform/main.tf` | Locals, API enablement |
| `terraform/iam.tf` | `composer` and `dataproc` service accounts, least-privilege project/bucket/dataset roles |
| `terraform/gcs.tf` | Buckets: `raw`, `code`, `dp-staging`, `dp-temp`, `bq-temp` (with lifecycle rules); uploads the PySpark job |
| `terraform/dataproc.tf` | Looks up your existing subnet. The cluster itself (fixed size, no autoscaling) is created by Airflow |
| `terraform/composer.tf` | Composer 3 environment, env vars consumed by the DAG, uploads the DAG |
| `terraform/bigquery.tf` | Datasets, partitioned/clustered tables, stored procedures |
| `terraform/schemas/*.json` | Table schemas |
| `terraform/sql/procedures/*.sql` | Procedure bodies (templated with project/dataset names) |
| `dags/ephemeral_dataproc_sales.py` | The Airflow DAG |
| `jobs/pyspark/transform_sales.py` | PySpark cleanse + load to BigQuery |
| `data/sample/` | Sample input file (includes a duplicate, a zero-quantity row and a null id that get filtered) |

## Deploy

Prereqs: Terraform ≥ 1.5, gcloud authenticated as someone with Owner (or equivalent) on the project.

### Network (set up manually, not by this Terraform)

Create a VPC and subnet in `region` yourself, then set `dataproc_subnetwork` in
`terraform.tfvars`. The subnet must have:

- **Private Google Access enabled.** Nodes are internal-IP only; `terraform plan` warns if this is off.
- **A firewall rule allowing all TCP/UDP/ICMP between VMs tagged `dataproc`**
  (or whatever you set in `dataproc_network_tags`). Dataproc cluster creation fails without it.
- Optional: ingress TCP 22 from `35.235.240.0/20` for IAP SSH debugging.
- Optional: Cloud NAT, only if jobs need internet (e.g. PyPI).
- **Shared VPC:** set `dataproc_subnetwork_project` to the host project and grant
  `roles/compute.networkUser` on the subnet to the Dataproc service agent
  (`service-<project-number>@dataproc-accounts.iam.gserviceaccount.com`) and the
  `dataproc` service account.

```powershell
gcloud auth application-default login
```

```powershell
cd terraform; Copy-Item terraform.tfvars.example terraform.tfvars
```

Edit `terraform.tfvars` (at minimum `project_id`), then:

```powershell
terraform init
```

```powershell
terraform apply
```

The Composer environment takes ~25 minutes on first create. Terraform uploads
both the DAG (to the Composer bucket) and the PySpark job (to the code bucket);
re-running `terraform apply` after editing either file redeploys it.

## Run it

Upload sample data for a date, then unpause / trigger the DAG with that logical date:

```powershell
gcloud storage cp ..\data\sample\sales_2026-11-25.csv "gs://$(terraform output -raw raw_bucket)/sales/dt=2026-11-25/"
```

```powershell
gcloud composer environments run sales-dev-composer --location us-central1 dags trigger -- ephemeral_dataproc_sales -e 2026-11-25
```

Check the results:

```sql
SELECT * FROM `<project>.sales_curated_dev.fact_sales` ORDER BY order_id;
SELECT * FROM `<project>.sales_curated_dev.daily_sales_summary`;
SELECT * FROM `<project>.sales_audit_dev.pipeline_runs` ORDER BY event_ts DESC;
```

## Design notes

- **Ephemeral cluster, with a safety net.** `delete_cluster` uses `ALL_DONE`, and the
  cluster also carries `idle_delete_ttl` (30 min) and `auto_delete_ttl` (4 h), so a
  crashed scheduler can't leave a cluster running.
- **Cluster name is unique per run** (`sales-<env>-<ts_nodash>`), so manual and
  scheduled runs never collide; `use_if_exists=True` lets a retry reuse it.
- **Idempotent end to end.** Spark overwrites only the `run_date` partition of
  staging; `sp_merge_sales` is a MERGE; the summary rebuilds the affected dates
  inside a transaction. Re-running or backfilling a date gives the same result.
- **Private networking.** Nodes have internal IPs only and reach GCS/BigQuery through
  Private Google Access on your own subnet. If a job needs PyPI or other internet
  access, add Cloud NAT to that network.
- **Config lives in Terraform.** The DAG reads `PIPELINE_*` env vars set on the
  Composer environment, so the same DAG file works in every environment.
- **Failure visibility.** Because `delete_cluster` always runs, a `watcher` task
  downstream of everything fails the DAG run if any task failed. If the input
  sensor times out, `delete_cluster` will also fail (no cluster exists); that's
  expected noise on an already-failed run.

## Prod hardening checklist

- Enable the GCS backend in `versions.tf`.
- Set `deletion_protection = true` and `force_destroy_buckets = false`.
- Use a separate tfvars per environment (`terraform apply -var-file=envs/prod.tfvars`).
- Consider CMEK on buckets/datasets, and Private IP Composer if your org requires it.
