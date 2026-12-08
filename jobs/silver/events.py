"""Silver: lake.bronze.gh_events -> lake.silver.events (common columns of every event).

For each day D (by created_at, UTC): take bronze rows with created_at in [D, D+1), drop
duplicate event_id, drop the payload, add derived columns, and overwrite partition D.
Rows are range-distributed and sorted by repo_id (WRITE ORDERED BY), so Parquet min/max
stats let per-repo queries skip files.

Run after bronze has loaded D and D+1 (events near midnight can sit in the next raw day).

  spark-submit jobs/silver/events.py --start 2025-03-03 [--end 2025-03-09]
"""
from datetime import timedelta

from pyspark.sql import functions as F

from common.dates import date_range_args, days
from common.runlog import JobRun, last_added_records
from common.session import get_spark

DDL = """
CREATE TABLE IF NOT EXISTS lake.silver.events (
  event_id BIGINT, event_type STRING, created_at TIMESTAMP, event_date DATE, event_hour INT,
  actor_id BIGINT, actor_login STRING, is_bot BOOLEAN,
  repo_id BIGINT, repo_name STRING, repo_owner STRING,
  org_id BIGINT, org_login STRING, public BOOLEAN)
USING iceberg
PARTITIONED BY (days(created_at))
TBLPROPERTIES (
  'write.target-file-size-bytes'='268435456',
  'write.parquet.compression-codec'='zstd')
"""


def bronze_day(spark, d):
    """Bronze rows whose created_at falls on day d (UTC)."""
    return (spark.table("lake.bronze.gh_events")
            .where((F.col("created_at") >= F.lit(str(d)).cast("timestamp"))
                   & (F.col("created_at") < F.lit(str(d + timedelta(days=1))).cast("timestamp"))))


def with_common(df):
    """Derived columns shared by silver.events and the typed tables."""
    return (df.withColumn("event_date", F.to_date("created_at"))
              .withColumn("event_hour", F.hour("created_at"))
              .withColumn("is_bot", F.coalesce(F.col("actor_login").endswith("[bot]"), F.lit(False)))
              .withColumn("repo_owner", F.split("repo_name", "/").getItem(0)))


def main():
    args = date_range_args(__doc__).parse_args()
    spark = get_spark("silver-events")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")
    spark.sql(DDL)
    spark.sql("ALTER TABLE lake.silver.events WRITE ORDERED BY repo_id")
    cols = spark.table("lake.silver.events").columns

    with JobRun(spark, "silver.events", vars(args)) as run:
        notes = []
        for d in days(args.start, args.end):
            src = bronze_day(spark, d)
            n_in = src.count()
            with_common(src.dropDuplicates(["event_id"])).select(*cols) \
                .writeTo("lake.silver.events").overwritePartitions()
            n_out = last_added_records(spark, "lake.silver.events")
            print(f"SILVER {d} bronze_rows={n_in} silver_rows={n_out} duplicates={n_in - n_out}", flush=True)
            notes.append(f"{d}:{n_in}->{n_out}")
            run.rows_in += n_in
            run.rows_out += n_out
        run.note = " ".join(notes)


if __name__ == "__main__":
    main()
