"""E1: raw JSON (.json.gz) vs plain Parquet vs Iceberg on the same events (Spark).

Dataset: the bronze rows of --start..--end (default 2025-03-03..04, 11.68M events). The same
logical columns are read from 4 storage formats:
  json_gz         raw GH Archive files, parsed with the explicit envelope schema (no inference)
  parquet_snappy  plain Parquet files written from bronze (Spark default codec)
  parquet_zstd    same, zstd codec (separates the codec effect from the table-format effect)
  iceberg_zstd    lake.bronze.gh_events itself (zstd, sorted by event_type, created_at per file)

  --prepare   write the two Parquet copies (s3a://lakehouse/experiments/e1/...) and print sizes
  default     run every query --runs times on every format; prints one "E1 ..." line per run

Queries:
  scan_all       read every row and the big columns (payload, names): full-read throughput
  count_by_type  GROUP BY event_type (needs 1 column)
  one_repo       COUNT(*) WHERE repo_name = <repo>
  fork_events    COUNT(*) WHERE event_type = 'ForkEvent' (rows sorted by type -> row-group skipping)
  distinct_actor COUNT(DISTINCT actor_id)
"""
import argparse
import time
from datetime import date

from pyspark.sql import functions as F

from bronze.load_day import ENVELOPE
from common.dates import days
from common.runlog import JobRun
from common.session import get_spark

BASE = "s3a://lakehouse/experiments/e1"
COLS = ["event_id", "event_type", "created_at", "actor_id", "actor_login", "repo_id", "repo_name",
        "org_id", "org_login", "public", "payload"]
# Rows per vectorized Parquet batch, for Spark's reader (spark.sql.parquet.columnarReaderBatchSize,
# set at session start) and Iceberg's Arrow reader (read option "batch-size"). Defaults are 4096 and
# 5000; Iceberg keeps its batch off-heap, and 5000 long payload strings got executors OOM-killed.
READ_BATCH = 1024


def path_size(spark, path):
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    s = fs.getContentSummary(p)
    return s.getLength(), s.getFileCount()


def frames(spark, ds, raw_base):
    raw = [f"{raw_base}/year={d:%Y}/month={d:%m}/day={d:%d}/" for d in ds]
    j = spark.read.schema(ENVELOPE).json(raw)
    json_df = j.select(
        F.col("id").cast("long").alias("event_id"), F.col("type").alias("event_type"),
        F.to_timestamp("created_at").alias("created_at"),
        F.col("actor.id").alias("actor_id"), F.col("actor.login").alias("actor_login"),
        F.col("repo.id").alias("repo_id"), F.col("repo.name").alias("repo_name"),
        F.col("org.id").alias("org_id"), F.col("org.login").alias("org_login"),
        "public", "payload")
    # Same vectorized batch size for both Parquet readers (see READ_BATCH).
    # Filter with date values: isin("2025-03-03", ...) casts the DATE column to string, Iceberg cannot
    # push that down, and the scan reads all 21 days (kept as results/e1_nopruning.csv).
    ice =(spark.read.format("iceberg").option("batch-size", str(READ_BATCH)).load("lake.bronze.gh_events")
           .where(F.col("source_date").isin(ds)))
    return {
        "json_gz": json_df,
        "parquet_snappy": spark.read.parquet(f"{BASE}/parquet_snappy"),
        "parquet_zstd": spark.read.parquet(f"{BASE}/parquet_zstd"),
        "iceberg_zstd": ice.select(*COLS),
    }, raw


def queries(repo):
    return {
        "scan_all": lambda df: df.agg(F.count("*"), F.sum(F.length("payload")),
                                      F.max("repo_name"), F.max("actor_login"), F.max("created_at")),
        "count_by_type": lambda df: df.groupBy("event_type").count(),
        "one_repo": lambda df: df.where(F.col("repo_name") == repo).agg(F.count("*")),
        "fork_events": lambda df: df.where(F.col("event_type") == "ForkEvent").agg(F.count("*")),
        "distinct_actor": lambda df: df.agg(F.countDistinct("actor_id")),
    }


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--start", type=date.fromisoformat, default=date(2025, 3, 3))
    ap.add_argument("--end", type=date.fromisoformat, default=date(2025, 3, 4))
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--repo", default="microsoft/vscode")
    ap.add_argument("--raw-base", default="s3a://gharchive-raw")
    ap.add_argument("--prepare", action="store_true")
    args = ap.parse_args()
    ds = list(days(args.start, args.end))

    spark = get_spark("e1-formats")
    spark.conf.set("spark.sql.parquet.columnarReaderBatchSize", str(READ_BATCH))
    with JobRun(spark, "e1.prepare" if args.prepare else "e1.formats", vars(args)) as run:
        if args.prepare:
            src = (spark.table("lake.bronze.gh_events")
                   .where(F.col("source_date").isin(ds)).select(*COLS))
            for codec in ("snappy", "zstd"):
                src.write.mode("overwrite").option("compression", codec).parquet(f"{BASE}/parquet_{codec}")
            run.rows_out = spark.read.parquet(f"{BASE}/parquet_zstd").count()

        fr, raw = frames(spark, ds, args.raw_base)
        # Storage size of each format (bytes, number of data files).
        sizes = {"json_gz": [sum(x) for x in zip(*(path_size(spark, r) for r in raw))],
                 "parquet_snappy": path_size(spark, f"{BASE}/parquet_snappy"),
                 "parquet_zstd": path_size(spark, f"{BASE}/parquet_zstd")}
        f = (spark.table("lake.bronze.gh_events.files")
             .where(F.col("partition.source_date").isin(ds))
             .agg(F.sum("file_size_in_bytes"), F.count("*")).first())
        sizes["iceberg_zstd"] = (f[0], f[1])
        for fmt, (b, n) in sizes.items():
            print(f"E1SIZE format={fmt} bytes={b} files={n}", flush=True)
        if args.prepare:
            return

        qs = queries(args.repo)
        notes = []
        for r in range(1, args.runs + 1):
            for q, fn in qs.items():
                for fmt, df in fr.items():
                    t0 = time.time()
                    out = fn(df).collect()
                    sec = time.time() - t0
                    val = ";".join(str(v) for v in out[0]) if len(out) == 1 else f"{len(out)} groups"
                    print(f"E1 run={r} query={q} format={fmt} seconds={sec:.2f} result={val}", flush=True)
                    notes.append(f"{r}/{q}/{fmt}={sec:.1f}")
        run.note = " ".join(notes)


if __name__ == "__main__":
    main()
