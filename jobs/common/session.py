"""Shared SparkSession builder for every job.

On the cluster, static settings (catalog, S3A endpoint, event log) come from the
SparkApplication sparkConf (infra/jobs/spark-job.tmpl.yaml). Secrets never appear there:
S3A reads AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY from the environment, and the Iceberg
JDBC catalog user/password are injected here from POSTGRES_USER / POSTGRES_PASSWORD.

Locally (no catalog configured, e.g. `docker run ... spark-submit`), catalog `lake` falls
back to an Iceberg Hadoop catalog in LOCAL_WAREHOUSE (default /tmp/warehouse).
"""
import os

from pyspark.sql import SparkSession

ICEBERG_EXT = "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"


def get_spark(app_name: str) -> SparkSession:
    b = SparkSession.builder.appName(app_name).config("spark.sql.session.timeZone", "UTC")
    if os.environ.get("POSTGRES_PASSWORD"):
        b = (b.config("spark.sql.catalog.lake.jdbc.user", os.environ["POSTGRES_USER"])
              .config("spark.sql.catalog.lake.jdbc.password", os.environ["POSTGRES_PASSWORD"]))
    else:  # local run: no catalog secret in the environment
        b =(b.config("spark.sql.extensions", ICEBERG_EXT)
              .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
              .config("spark.sql.catalog.lake.type", "hadoop")
              .config("spark.sql.catalog.lake.warehouse",
                      os.environ.get("LOCAL_WAREHOUSE", "/tmp/warehouse")))
    return b.getOrCreate()
