"""E4b: scale-out on a CPU-heavy job, the bronze step of one raw day (gunzip + JSON envelope parse + sort + write).

Same transformation as jobs/bronze/load_day.py (same ENVELOPE schema, same columns, rows sorted by
event_type, created_at inside each file), but written with CREATE OR REPLACE to an experiment table, so the
real lake.bronze.gh_events is never touched. Each timed run reads the 24 .json.gz files of the day again from
MinIO (no cache). Gzip files are not splittable: one task per hour file, 24 tasks for the read stage.

  spark-submit jobs/experiments/bronze_scale.py --day 2025-03-12 --runs 3 [--out lake.exp.bronze_scale]

Prints:  EB start run=<n>
         EB run=<n> day=<d> seconds=<s> rows_out=<n> checksum=<n>
"""
import argparse
import time
from datetime import date

from pyspark.sql import functions as F

from bronze.load_day import ENVELOPE
from common.runlog import JobRun
from common.session import get_spark


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--day", type=date.fromisoformat, default=date(2025, 3, 12))
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--raw-base", default="s3a://gharchive-raw")
    ap.add_argument("--out", default="lake.exp.bronze_scale")
    args = ap.parse_args()

    spark = get_spark("bronze-scale")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.exp")
    d = args.day
    path = f"{args.raw_base}/year={d:%Y}/month={d:%m}/day={d:%d}/"
    with JobRun(spark, "exp.bronze_scale", vars(args)) as run:
        notes = []
        for r in range(1, args.runs + 1):
            print(f"EB start run={r}", flush=True)
            t0 = time.time()
            ev = (spark.read.text(path)
                  .withColumn("_source_file", F.input_file_name())
                  .withColumn("j", F.from_json("value", ENVELOPE)))
            valid = F.coalesce(F.col("j.id").isNotNull() & F.col("j.type").isNotNull()
                               & F.col("j.created_at").isNotNull(), F.lit(False))
            (ev.where(valid).select(
                F.col("j.id").cast("long").alias("event_id"),
                F.col("j.type").alias("event_type"),
                F.to_timestamp("j.created_at").alias("created_at"),
                F.col("j.actor.id").alias("actor_id"), F.col("j.actor.login").alias("actor_login"),
                F.col("j.repo.id").alias("repo_id"), F.col("j.repo.name").alias("repo_name"),
                F.col("j.org.id").alias("org_id"), F.col("j.org.login").alias("org_login"),
                F.col("j.public").alias("public"), F.col("j.payload").alias("payload"),
                F.lit(d).alias("source_date"), "_source_file")
             .sortWithinPartitions("event_type", "created_at")
             .writeTo(args.out).using("iceberg")
             .tableProperty("write.parquet.compression-codec", "zstd")
             .createOrReplace())
            sec = time.time() - t0
            n, chk = spark.sql(f"SELECT count(*), sum(hash(event_id)) FROM {args.out}").first()
            print(f"EB run={r} day={d} seconds={sec:.2f} rows_out={n} checksum={chk}", flush=True)
            notes.append(f"{r}={sec:.1f}s")
            run.rows_in = run.rows_out = n
        run.note = " ".join(notes)


if __name__ == "__main__":
    main()
