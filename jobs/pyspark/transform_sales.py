"""Cleanse raw sales CSVs from GCS and load one run_date partition into BigQuery staging.

Runs on the ephemeral Dataproc cluster (image 2.1+ ships the spark-bigquery connector).

Example:
  transform_sales.py \
    --input "gs://<raw>/sales/dt=2026-11-25/*.csv" \
    --output-table "<project>.sales_staging_dev.sales_stg" \
    --run-date 2026-11-25 \
    --temp-bucket <bq-temp-bucket>
"""
import argparse
import logging
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

RAW_SCHEMA = T.StructType([
    T.StructField("order_id", T.StringType()),
    T.StructField("customer_id", T.StringType()),
    T.StructField("product_id", T.StringType()),
    T.StructField("quantity", T.IntegerType()),
    T.StructField("unit_price", T.DecimalType(18, 2)),
    T.StructField("currency", T.StringType()),
    T.StructField("country", T.StringType()),
    T.StructField("order_ts", T.TimestampType()),
])


def parse_args(argv):
    p = argparse.ArgumentParser()
    p.add_argument("--input", required=True, help="GCS glob of raw CSV files")
    p.add_argument("--output-table", required=True, help="project.dataset.table")
    p.add_argument("--run-date", required=True, help="YYYY-MM-DD (Airflow ds)")
    p.add_argument("--temp-bucket", required=True, help="GCS bucket for indirect BQ writes")
    return p.parse_args(argv)


def transform(df, run_date):
    trimmed = [F.trim(F.col(c)).alias(c) if t == T.StringType() else F.col(c)
               for c, t in ((f.name, f.dataType) for f in RAW_SCHEMA.fields)]
    return (
        df.select(*trimmed, F.input_file_name().alias("source_file"))
        .withColumn("currency", F.upper("currency"))
        .withColumn("country", F.upper("country"))
        .filter(F.col("order_id").isNotNull() & (F.col("order_id") != ""))
        .filter(F.col("order_ts").isNotNull())
        .filter(F.col("quantity") > 0)
        .filter(F.col("unit_price") >= 0)
        .withColumn("amount", (F.col("quantity") * F.col("unit_price")).cast(T.DecimalType(18, 2)))
        .withColumn("order_date", F.to_date("order_ts"))
        .withColumn("run_date", F.to_date(F.lit(run_date)))
        .withColumn("ingest_ts", F.current_timestamp())
        .dropDuplicates(["order_id"])
        .select(
            "order_id", "customer_id", "product_id", "quantity", "unit_price", "amount",
            "currency", "country", "order_ts", "order_date", "source_file", "run_date", "ingest_ts",
        )
    )


def main(argv):
    args = parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    log = logging.getLogger("transform_sales")

    spark = (
        SparkSession.builder.appName(f"transform_sales_{args.run_date}")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    raw = (
        spark.read.option("header", True)
        .option("mode", "DROPMALFORMED")
        .option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ss[XXX]")
        .schema(RAW_SCHEMA)
        .csv(args.input)
    )

    out = transform(raw, args.run_date).cache()
    rows = out.count()
    log.info("Rows after cleansing: %d", rows)
    if rows == 0:
        raise RuntimeError(f"No valid rows found in {args.input}")

    # Overwrite only this run's partition -> re-runs / backfills are idempotent.
    (
        out.write.format("bigquery")
        .option("table", args.output_table)
        .option("writeMethod", "indirect")
        .option("temporaryGcsBucket", args.temp_bucket)
        .option("partitionField", "run_date")
        .option("partitionType", "DAY")
        .option("datePartition", args.run_date.replace("-", ""))
        .mode("overwrite")
        .save()
    )
    log.info("Wrote %d rows to %s$%s", rows, args.output_table, args.run_date.replace("-", ""))
    spark.stop()


if __name__ == "__main__":
    main(sys.argv[1:])
