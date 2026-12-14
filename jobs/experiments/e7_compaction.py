"""E7 (stretch goal "storage compaction"): small files from hourly appends, then Iceberg maintenance.

Table lake.exp.e7_events holds the same week as E3 (silver.events 2025-03-03 -> 03-09) with the
same spec and properties as layout L1 (days(created_at), zstd, 256 MB target file size). Only the
way it is written differs:

  build    CREATE the empty table, then append the week one hour at a time (168 commits, one file
           per hourly batch), as an hourly incremental ingestion would. -> many small files,
           168 manifests, 169 snapshots.
  binpack  CALL system.rewrite_data_files (bin-packing): merge small files of each partition
           into files up to the target size. Rows are unchanged.
  sort     CALL system.rewrite_data_files with strategy 'sort' on repo_id: same merge, and rows
           are clustered by repo_id so min/max statistics can skip files for one-repo queries.
  expire   CALL system.expire_snapshots (keep only the current snapshot): deletes the data and
           metadata files that no snapshot references any more.

Every mode ends with one "E7STATE" line (files, partitions, bytes, snapshots, manifests, rows of
the current snapshot); compaction modes also print one "E7CALL" line with the procedure's
output and its duration. Queries are timed on Trino by experiments/run_e7.sh.

  spark-submit jobs/experiments/e7_compaction.py --mode build|binpack|sort|expire
"""
import argparse
import time
from datetime import date, datetime, timedelta

from common.runlog import JobRun
from common.session import get_spark

TABLE = "lake.exp.e7_events"
START, END = date(2025, 3, 3), date(2025, 3, 9)


def state(spark, mode):
    f = spark.sql(f"""SELECT count(*) AS files, count(DISTINCT partition) AS partitions,
                             coalesce(sum(file_size_in_bytes), 0) AS bytes,
                             coalesce(sum(record_count), 0) AS rows,
                             coalesce(min(file_size_in_bytes), 0) AS min_b,
                             coalesce(max(file_size_in_bytes), 0) AS max_b
                      FROM {TABLE}.files""").first()
    snaps = spark.sql(f"SELECT count(*) FROM {TABLE}.snapshots").first()[0]
    mans = spark.sql(f"SELECT count(*) FROM {TABLE}.manifests").first()[0]
    line = (f"mode={mode} files={f.files} partitions={f.partitions} bytes={f.bytes} rows={f.rows} "
            f"avg_file_mb={(f.bytes / f.files / 1e6) if f.files else 0:.2f} "
            f"min_file_kb={f.min_b / 1e3:.1f} max_file_mb={f.max_b / 1e6:.1f} "
            f"snapshots={snaps} manifests={mans}")
    print(f"E7STATE {line}", flush=True)
    return f.rows, line


def build(spark):
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TABLE} USING iceberg PARTITIONED BY (days(created_at))
        TBLPROPERTIES ('write.parquet.compression-codec'='zstd',
                       'write.target-file-size-bytes'='268435456')
        AS SELECT * FROM lake.silver.events WHERE false""")
    total = 0
    d = START
    while d <= END:
        day = spark.table("lake.silver.events").where(
            f"created_at >= TIMESTAMP '{d} 00:00:00' AND created_at < TIMESTAMP '{d + timedelta(days=1)} 00:00:00'")
        day = day.persist()  # read the day once, then cut it into 24 hourly batches
        for h in range(24):
            t0 = datetime(d.year, d.month, d.day, h)
            batch = day.where(f"created_at >= TIMESTAMP '{t0}' AND created_at < TIMESTAMP '{t0 + timedelta(hours=1)}'")
            batch.coalesce(1).writeTo(TABLE).append()  # one file per hourly batch
        total += day.count()
        day.unpersist()
        print(f"E7BUILD day={d} rows_so_far={total}", flush=True)
        d += timedelta(days=1)
    return total


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--mode", required=True, choices=["build", "binpack", "sort", "expire"])
    args = ap.parse_args()
    spark = get_spark(f"e7-{args.mode}")
    with JobRun(spark, f"e7.{args.mode}", vars(args)) as run:
        t0 = time.time()
        if args.mode == "build":
            spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.exp")
            run.rows_in = build(spark)
            out = None
        elif args.mode == "binpack":
            out = spark.sql(f"""CALL lake.system.rewrite_data_files(table => 'exp.e7_events',
                                options => map('target-file-size-bytes', '268435456'))""").first()
        elif args.mode == "sort":
            out = spark.sql(f"""CALL lake.system.rewrite_data_files(table => 'exp.e7_events',
                                strategy => 'sort', sort_order => 'repo_id',
                                options => map('target-file-size-bytes', '268435456',
                                               'rewrite-all', 'true'))""").first()
        else:
            # session time zone is UTC, so a UTC literal; a minute ahead covers every snapshot so far
            cutoff = (datetime.utcnow() + timedelta(minutes=1)).strftime("%Y-%m-%d %H:%M:%S")
            out = spark.sql(f"""CALL lake.system.expire_snapshots(table => 'exp.e7_events',
                                older_than => TIMESTAMP '{cutoff}', retain_last => 1)""").first()
        secs = time.time() - t0
        if out is not None:
            print(f"E7CALL mode={args.mode} seconds={secs:.1f} "
                  + " ".join(f"{k}={v}" for k, v in out.asDict().items()), flush=True)
        rows, line = state(spark, args.mode)
        run.rows_out = rows
        run.note = f"seconds={secs:.1f} {line}"


if __name__ == "__main__":
    main()
