"""E3: build the same week of silver.events in 3 Iceberg partition layouts (Spark CTAS).

  L1  lake.exp.e3_l1_days        PARTITIONED BY days(created_at)
  L2  lake.exp.e3_l2_month_bucket PARTITIONED BY months(created_at), bucket(16, repo_id)
  L3  lake.exp.e3_l3_days_type   PARTITIONED BY days(created_at), event_type

Same rows, same codec (zstd), same target file size; only the partition spec differs. The
queries are then timed on Trino by experiments/run_e3.sh. Prints one "E3TABLE" line per layout
with rows, data files and average file size (from the table's files metadata).

  spark-submit jobs/experiments/e3_layouts.py [--start 2025-03-03 --end 2025-03-09]
"""
import argparse
from datetime import date, timedelta

from common.runlog import JobRun
from common.session import get_spark

LAYOUTS = {
    "e3_l1_days": "days(created_at)",
    "e3_l2_month_bucket": "months(created_at), bucket(16, repo_id)",
    "e3_l3_days_type": "days(created_at), event_type",
}


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--start", type=date.fromisoformat, default=date(2025, 3, 3))
    ap.add_argument("--end", type=date.fromisoformat, default=date(2025, 3, 9))
    args = ap.parse_args()
    end_excl = args.end + timedelta(days=1)

    spark = get_spark("e3-layouts")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.exp")
    with JobRun(spark, "e3.layouts", vars(args)) as run:
        notes = []
        for name, spec in LAYOUTS.items():
            t = f"lake.exp.{name}"
            spark.sql(f"""
                CREATE OR REPLACE TABLE {t} USING iceberg PARTITIONED BY ({spec})
                TBLPROPERTIES ('write.parquet.compression-codec'='zstd',
                               'write.target-file-size-bytes'='268435456')
                AS SELECT * FROM lake.silver.events
                WHERE created_at >= TIMESTAMP '{args.start} 00:00:00'
                  AND created_at <  TIMESTAMP '{end_excl} 00:00:00'""")
            r = spark.sql(f"""SELECT sum(record_count), count(*), sum(file_size_in_bytes),
                                     count(DISTINCT partition), min(file_size_in_bytes),
                                     max(file_size_in_bytes)
                              FROM {t}.files""").first()
            line = (f"layout={name} rows={r[0]} files={r[1]} bytes={r[2]} partitions={r[3]} "
                    f"avg_file_mb={r[2] / r[1] / 1e6:.1f} min_file_kb={r[4] / 1e3:.1f} "
                    f"max_file_mb={r[5] / 1e6:.1f}")
            print(f"E3TABLE {line}", flush=True)
            notes.append(line)
            run.rows_out += r[0]
        run.note = " | ".join(notes)


if __name__ == "__main__":
    main()
