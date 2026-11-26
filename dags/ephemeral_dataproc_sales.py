"""Daily sales pipeline on an ephemeral Dataproc cluster, orchestrated by Cloud Composer.

  wait_for_input ─► log_start ─► create_cluster ─► run_spark ─┬─► delete_cluster (ALL_DONE)
                                                              └─► sp_merge_sales ─► sp_dq_checks
                                                                   ─► sp_build_daily_summary ─► log_success
  any failure ─► log_failure, and `watcher` marks the DAG run failed
  (needed because delete_cluster always runs and would otherwise mask failures).

All environment-specific settings come from Composer env vars set by Terraform.
"""
import os
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.decorators import task
from airflow.exceptions import AirflowException
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from airflow.providers.google.cloud.operators.dataproc import (
    DataprocCreateClusterOperator,
    DataprocDeleteClusterOperator,
    DataprocSubmitJobOperator,
)
from airflow.providers.google.cloud.sensors.gcs import GCSObjectsWithPrefixExistenceSensor
from airflow.utils.trigger_rule import TriggerRule

ENV = os.environ.get("PIPELINE_ENV", "dev")
PROJECT_ID = os.environ["PIPELINE_PROJECT_ID"]
REGION = os.environ["PIPELINE_REGION"]
BQ_LOCATION = os.environ["PIPELINE_BQ_LOCATION"]

RAW_BUCKET = os.environ["PIPELINE_RAW_BUCKET"]
CODE_BUCKET = os.environ["PIPELINE_CODE_BUCKET"]
DP_STAGING_BUCKET = os.environ["PIPELINE_DP_STAGING_BUCKET"]
DP_TEMP_BUCKET = os.environ["PIPELINE_DP_TEMP_BUCKET"]
BQ_TEMP_BUCKET = os.environ["PIPELINE_BQ_TEMP_BUCKET"]

DP_SERVICE_ACCOUNT = os.environ["PIPELINE_DP_SERVICE_ACCOUNT"]
DP_SUBNET = os.environ["PIPELINE_DP_SUBNET"]
DP_NETWORK_TAGS = [t for t in os.environ.get("PIPELINE_DP_NETWORK_TAGS", "dataproc").split(",") if t]
DP_IMAGE_VERSION = os.environ.get("PIPELINE_DP_IMAGE_VERSION", "2.2-debian12")
DP_MASTER_TYPE = os.environ.get("PIPELINE_DP_MASTER_TYPE", "n2-standard-4")
DP_WORKER_TYPE = os.environ.get("PIPELINE_DP_WORKER_TYPE", "n2-standard-4")
DP_PRIMARY_WORKERS = int(os.environ.get("PIPELINE_DP_PRIMARY_WORKERS", "2"))
DP_IDLE_TTL = int(os.environ.get("PIPELINE_DP_IDLE_TTL_SECONDS", "1800"))
DP_MAX_AGE = int(os.environ.get("PIPELINE_DP_MAX_AGE_SECONDS", "14400"))

STAGING_DS = os.environ["PIPELINE_STAGING_DATASET"]
CURATED_DS = os.environ["PIPELINE_CURATED_DATASET"]
AUDIT_DS = os.environ["PIPELINE_AUDIT_DATASET"]

DAG_ID = "ephemeral_dataproc_sales"

# Unique per run (manual + scheduled runs never collide); lowercase, <= 51 chars.
CLUSTER_NAME = f"sales-{ENV}-" + "{{ ts_nodash | lower }}"
INPUT_PREFIX = "sales/dt={{ ds }}/"

CLUSTER_CONFIG = {
    "config_bucket": DP_STAGING_BUCKET,
    "temp_bucket": DP_TEMP_BUCKET,
    "gce_cluster_config": {
        "subnetwork_uri": DP_SUBNET,
        "internal_ip_only": True,
        "service_account": DP_SERVICE_ACCOUNT,
        "service_account_scopes": ["https://www.googleapis.com/auth/cloud-platform"],
        "tags": DP_NETWORK_TAGS,
    },
    "master_config": {
        "num_instances": 1,
        "machine_type_uri": DP_MASTER_TYPE,
        "disk_config": {"boot_disk_type": "pd-balanced", "boot_disk_size_gb": 100},
    },
    "worker_config": {
        "num_instances": DP_PRIMARY_WORKERS,
        "machine_type_uri": DP_WORKER_TYPE,
        "disk_config": {"boot_disk_type": "pd-balanced", "boot_disk_size_gb": 100},
    },
    "software_config": {
        "image_version": DP_IMAGE_VERSION,
        "properties": {
            "spark:spark.sql.adaptive.enabled": "true",
            "dataproc:dataproc.logging.stackdriver.job.driver.enable": "true",
        },
    },
    # Safety net: cluster deletes itself even if delete_cluster never runs.
    "lifecycle_config": {
        "idle_delete_ttl": {"seconds": DP_IDLE_TTL},
        "auto_delete_ttl": {"seconds": DP_MAX_AGE},
    },
}

PYSPARK_JOB = {
    "reference": {"project_id": PROJECT_ID},
    "placement": {"cluster_name": CLUSTER_NAME},
    "labels": {"dag": DAG_ID.replace("_", "-"), "run-date": "{{ ds_nodash }}"},
    "pyspark_job": {
        "main_python_file_uri": f"gs://{CODE_BUCKET}/jobs/transform_sales.py",
        "args": [
            "--input", f"gs://{RAW_BUCKET}/{INPUT_PREFIX}*.csv",
            "--output-table", f"{PROJECT_ID}.{STAGING_DS}.sales_stg",
            "--run-date", "{{ ds }}",
            "--temp-bucket", BQ_TEMP_BUCKET,
        ],
    },
}


def call_proc(task_id, sql, **kwargs):
    """Run a BigQuery CALL statement as a query job."""
    return BigQueryInsertJobOperator(
        task_id=task_id,
        project_id=PROJECT_ID,
        location=BQ_LOCATION,
        configuration={"query": {"query": sql, "useLegacySql": False}},
        **kwargs,
    )


def log_run(task_id, status, message, **kwargs):
    return call_proc(
        task_id,
        f"CALL `{PROJECT_ID}.{AUDIT_DS}.sp_log_run`("
        f"'{DAG_ID}', '{{{{ run_id }}}}', DATE '{{{{ ds }}}}', '{status}', '{message}')",
        **kwargs,
    )


default_args = {
    "owner": "data-eng",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id=DAG_ID,
    description="GCS -> ephemeral Dataproc (PySpark) -> BigQuery staging -> stored procs -> curated",
    schedule="0 3 * * *",
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=4),
    default_args=default_args,
    tags=["dataproc", "ephemeral", "bigquery", ENV],
) as dag:

    wait_for_input = GCSObjectsWithPrefixExistenceSensor(
        task_id="wait_for_input",
        bucket=RAW_BUCKET,
        prefix=INPUT_PREFIX,
        mode="reschedule",
        poke_interval=300,
        timeout=60 * 60 * 3,
    )

    log_start = log_run("log_start", "STARTED", "pipeline started")

    create_cluster = DataprocCreateClusterOperator(
        task_id="create_cluster",
        project_id=PROJECT_ID,
        region=REGION,
        cluster_name=CLUSTER_NAME,
        cluster_config=CLUSTER_CONFIG,
        labels={"env": ENV, "dag": DAG_ID.replace("_", "-"), "ephemeral": "true"},
        use_if_exists=True,          # a retry reuses the cluster instead of failing
        delete_on_error=True,        # a cluster stuck in ERROR is removed
        retries=1,
    )

    run_spark = DataprocSubmitJobOperator(
        task_id="run_spark_transform",
        project_id=PROJECT_ID,
        region=REGION,
        job=PYSPARK_JOB,
        execution_timeout=timedelta(hours=2),
    )

    delete_cluster = DataprocDeleteClusterOperator(
        task_id="delete_cluster",
        project_id=PROJECT_ID,
        region=REGION,
        cluster_name=CLUSTER_NAME,
        trigger_rule=TriggerRule.ALL_DONE,  # always tear down, success or failure
        retries=3,
    )

    merge_sales = call_proc(
        "sp_merge_sales",
        f"CALL `{PROJECT_ID}.{CURATED_DS}.sp_merge_sales`(DATE '{{{{ ds }}}}')",
    )

    dq_checks = call_proc(
        "sp_dq_checks",
        f"CALL `{PROJECT_ID}.{CURATED_DS}.sp_dq_checks`(DATE '{{{{ ds }}}}')",
        retries=0,  # assertion failures are deterministic
    )

    build_summary = call_proc(
        "sp_build_daily_summary",
        f"CALL `{PROJECT_ID}.{CURATED_DS}.sp_build_daily_summary`(DATE '{{{{ ds }}}}')",
    )

    log_success = log_run("log_success", "SUCCEEDED", "pipeline succeeded")

    log_failure = log_run(
        "log_failure", "FAILED", "pipeline failed - see Airflow logs",
        trigger_rule=TriggerRule.ONE_FAILED,
    )

    @task(trigger_rule=TriggerRule.ONE_FAILED, retries=0)
    def watcher():
        raise AirflowException("An upstream task failed; marking the DAG run as failed.")

    wait_for_input >> log_start >> create_cluster >> run_spark
    run_spark >> delete_cluster
    run_spark >> merge_sales >> dq_checks >> build_summary >> log_success
    [wait_for_input, log_start, create_cluster, run_spark,
     merge_sales, dq_checks, build_summary] >> log_failure

    # Watcher must be downstream of every other task.
    list(dag.tasks) >> watcher()
