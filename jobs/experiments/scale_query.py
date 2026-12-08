"""E2/E4/E5/E6: one expensive query, timed on Spark (the repo growth z-score of gold.repo_growth_daily).

For each (day, repo) of silver.events in --start..--end: events and distinct human actors (shuffle 1,
by day + repo), then mean/std of the previous 7 days per repo (shuffle 2, window by repo), then z for
repo-days with >= 10 human actors. The result is written with CREATE OR REPLACE to an Iceberg table,
so every run ends with a real, atomic commit (E5 checks that a killed executor leaves no partial data).

  spark-submit jobs/experiments/scale_query.py --start 2025-03-03 --end 2025-03-09 --runs 3
     [--variant base|prefilter] [--out lake.exp.scale_out] [--explain]

Variants (same output, checked by the checksum):
  base       window over every repo-day
  prefilter  E6 alternative: window only over repos that reach 10 human actors on some day
             (most repo-days have 1-2 actors, so the second shuffle gets much smaller)

Prints:  EQSNAP when=before|after table=<t> snapshots=<n> ...
         EQ start run=<n>          (right before each timed run; experiments/run_e5.sh waits for it)
         EQ run=<n> variant=<v> rows_in=<n> seconds=<s> rows_out=<n> checksum=<n>
"""
import argparse
import time
from datetime import date, timedelta

from pyspark.sql.utils import AnalysisException

from common.runlog import JobRun
from common.session import get_spark


def query(start: date, end: date, variant: str) -> str:
    # Filter on created_at (the partition source column) so Iceberg prunes days.
    rng = (f"created_at >= TIMESTAMP '{start} 00:00:00' "
           f"AND created_at < TIMESTAMP '{end + timedelta(days=1)} 00:00:00'")
    daily = f"""
      SELECT event_date, repo_id, count(*) AS events,
             count(DISTINCT CASE WHEN NOT is_bot THEN actor_id END) AS human_actors
      FROM lake.silver.events WHERE {rng} GROUP BY event_date, repo_id"""
    if variant == "base":
        src = "d"
    else:  # prefilter: keep every repo-day of the repos that can appear in the output
        src = ("(SELECT d.* FROM d LEFT SEMI JOIN "
               "(SELECT DISTINCT repo_id FROM d WHERE human_actors >= 10) k ON d.repo_id = k.repo_id)")
    return f"""
    WITH d AS ({daily}),
    x AS (SELECT *, datediff(event_date, DATE '{start}') AS dn FROM {src}),
    b AS (
      SELECT *, sum(human_actors) OVER w AS base_sum, sum(human_actors * human_actors) OVER w AS base_sumsq
      FROM x WINDOW w AS (PARTITION BY repo_id ORDER BY dn RANGE BETWEEN 7 PRECEDING AND 1 PRECEDING)),
    s AS (
      SELECT event_date, repo_id, events, human_actors,
             coalesce(base_sum, 0) / 7.0 AS base_mean,
             sqrt(greatest(coalesce(base_sumsq, 0) / 7.0 - power(coalesce(base_sum, 0) / 7.0, 2), 0)) AS base_std
      FROM b)
    SELECT *, (human_actors - base_mean) / (base_std + 1) AS z FROM s WHERE human_actors >= 10"""


def snapshots(spark, table: str, when: str):
    try:
        spark.table(table)
    except AnalysisException:
        print(f"EQSNAP when={when} table={table} snapshots=0", flush=True)
        return
    s = spark.sql(f"SELECT count(*) AS n, max_by(operation, committed_at) AS op, "
                  f"max_by(summary['added-records'], committed_at) AS added FROM {table}.snapshots").first()
    print(f"EQSNAP when={when} table={table} snapshots={s.n} last_operation={s.op} last_added={s.added}",
          flush=True)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--start", type=date.fromisoformat, default=date(2025, 3, 3))
    ap.add_argument("--end", type=date.fromisoformat, default=date(2025, 3, 9))
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--variant", default="base", choices=["base", "prefilter"])
    ap.add_argument("--out", default="lake.exp.scale_out")
    ap.add_argument("--explain", action="store_true", help="print explain('formatted') of the query")
    args = ap.parse_args()

    spark = get_spark("scale-query")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.exp")
    sql = query(args.start, args.end, args.variant)
    with JobRun(spark, f"exp.scale_query.{args.variant}", vars(args)) as run:
        run.rows_in = spark.sql(
            f"SELECT count(*) FROM lake.silver.events WHERE created_at >= TIMESTAMP '{args.start} 00:00:00' "
            f"AND created_at < TIMESTAMP '{args.end + timedelta(days=1)} 00:00:00'").first()[0]
        if args.explain:
            print("EQPLAN-BEGIN", flush=True)
            spark.sql(sql).explain("formatted")
            print("EQPLAN-END", flush=True)
        snapshots(spark, args.out, "before")
        notes = []
        for r in range(1, args.runs + 1):
            print(f"EQ start run={r}", flush=True)
            t0 = time.time()
            spark.sql(f"CREATE OR REPLACE TABLE {args.out} USING iceberg "
                      f"TBLPROPERTIES ('write.parquet.compression-codec'='zstd') AS {sql}")
            sec = time.time() - t0
            n, chk = spark.sql(f"SELECT count(*), sum(hash(event_date, repo_id, events, human_actors, "
                               f"round(z, 6))) FROM {args.out}").first()
            print(f"EQ run={r} variant={args.variant} rows_in={run.rows_in} seconds={sec:.2f} "
                  f"rows_out={n} checksum={chk}", flush=True)
            notes.append(f"{r}={sec:.1f}s")
            run.rows_out = n
        snapshots(spark, args.out, "after")
        run.note = " ".join(notes)


if __name__ == "__main__":
    main()
