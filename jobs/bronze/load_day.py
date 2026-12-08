"""Bronze: raw GH Archive hour files -> lake.bronze.gh_events (one partition per raw day).

For each day D:
  1. read the 24 raw .json.gz files of D as text (one line = one event);
  2. parse only the envelope with an explicit schema; payload is kept verbatim as a JSON string;
  3. overwrite partition source_date = D (idempotent: re-running a day never duplicates rows);
  4. compare rows written with the line count in the ingest manifest; lines that failed to parse
     (no id/type/created_at) go to lake.bronze.quarantine with the raw text.

Partitioned by source_date (date of the raw file), not by created_at: an event whose created_at
falls on another day cannot make an overwrite of day D wipe a neighbouring partition.

  spark-submit jobs/bronze/load_day.py --start 2025-03-03 [--end 2025-03-09] [--raw-base s3a://gharchive-raw]
"""
from pyspark.sql import functions as F, types as T

from common.dates import date_range_args, days
from common.runlog import JobRun, last_added_records
from common.session import get_spark

ENVELOPE = T.StructType([
    T.StructField("id", T.StringType()),
    T.StructField("type", T.StringType()),
    T.StructField("actor", T.StructType([T.StructField("id", T.LongType()),
                                         T.StructField("login", T.StringType())])),
    T.StructField("repo", T.StructType([T.StructField("id", T.LongType()),
                                        T.StructField("name", T.StringType())])),
    T.StructField("org", T.StructType([T.StructField("id", T.LongType()),
                                       T.StructField("login", T.StringType())])),
    T.StructField("payload", T.StringType()),  # StringType keeps the nested JSON as raw text
    T.StructField("public", T.BooleanType()),
    T.StructField("created_at", T.StringType()),
])

DDL_EVENTS = """
CREATE TABLE IF NOT EXISTS lake.bronze.gh_events (
  event_id BIGINT, event_type STRING, created_at TIMESTAMP,
  actor_id BIGINT, actor_login STRING, repo_id BIGINT, repo_name STRING,
  org_id BIGINT, org_login STRING, public BOOLEAN, payload STRING,
  source_date DATE, _source_file STRING, _ingested_at TIMESTAMP)
USING iceberg
PARTITIONED BY (source_date)
TBLPROPERTIES (
  'write.target-file-size-bytes'='268435456',
  'write.parquet.compression-codec'='zstd',
  'write.distribution-mode'='none')
"""
DDL_QUARANTINE = """
CREATE TABLE IF NOT EXISTS lake.bronze.quarantine (
  raw_line STRING, reason STRING, source_date DATE, _source_file STRING, _ingested_at TIMESTAMP)
USING iceberg
PARTITIONED BY (source_date)
"""


def main():
    p = date_range_args(__doc__)
    p.add_argument("--raw-base", default="s3a://gharchive-raw")
    p.add_argument("--manifest-base", default="s3a://lakehouse/ops/ingest_manifest")
    args = p.parse_args()

    spark = get_spark("bronze-load")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.bronze")
    spark.sql(DDL_EVENTS)
    # Sort rows by event type inside each file: typed silver jobs then skip row groups of other types.
    spark.sql("ALTER TABLE lake.bronze.gh_events WRITE LOCALLY ORDERED BY event_type, created_at")
    spark.sql(DDL_QUARANTINE)

    with JobRun(spark, "bronze.load_day", vars(args)) as run:
        notes = []
        for d in days(args.start, args.end):
            path = f"{args.raw_base}/year={d:%Y}/month={d:%m}/day={d:%d}/"
            ev = (spark.read.text(path)
                  .withColumn("_source_file", F.input_file_name())
                  .withColumn("j", F.from_json("value", ENVELOPE)))
            valid = F.coalesce(F.col("j.id").isNotNull() & F.col("j.type").isNotNull()
                               & F.col("j.created_at").isNotNull(), F.lit(False))
            bronze = ev.where(valid).select(
                F.col("j.id").cast("long").alias("event_id"),
                F.col("j.type").alias("event_type"),
                F.to_timestamp("j.created_at").alias("created_at"),
                F.col("j.actor.id").alias("actor_id"), F.col("j.actor.login").alias("actor_login"),
                F.col("j.repo.id").alias("repo_id"), F.col("j.repo.name").alias("repo_name"),
                F.col("j.org.id").alias("org_id"), F.col("j.org.login").alias("org_login"),
                F.col("j.public").alias("public"), F.col("j.payload").alias("payload"),
                F.lit(d).alias("source_date"), "_source_file",
                F.current_timestamp().alias("_ingested_at"))
            bronze.writeTo("lake.bronze.gh_events").overwritePartitions()
            written = last_added_records(spark, "lake.bronze.gh_events")

            manifest = spark.read.option("multiLine", True).json(f"{args.manifest_base}/date={d}/")
            expected = manifest.agg(F.sum("lines")).first()[0] or 0

            # Quarantine: clear the day, then (second pass only if needed) store unparseable lines.
            spark.sql(f"DELETE FROM lake.bronze.quarantine WHERE source_date = DATE '{d}'")
            bad = 0
            if written != expected:
                (ev.where(~valid).select(
                    F.col("value").alias("raw_line"),
                    F.when(F.col("j").isNull() | F.col("j.id").isNull(), "unparseable_or_no_id")
                     .otherwise("missing_type_or_created_at").alias("reason"),
                    F.lit(d).alias("source_date"), "_source_file",
                    F.current_timestamp().alias("_ingested_at"))
                 .writeTo("lake.bronze.quarantine").append())
                bad = last_added_records(spark, "lake.bronze.quarantine")
            check = "OK" if written + bad == expected else "MISMATCH"
            print(f"BRONZE {d} manifest_lines={expected} bronze={written} quarantine={bad} check={check}",
                  flush=True)
            notes.append(f"{d}:{written}+{bad}/{expected}:{check}")
            run.rows_in += expected
            run.rows_out += written
        run.note = " ".join(notes)


if __name__ == "__main__":
    main()
