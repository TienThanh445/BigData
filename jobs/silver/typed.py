"""Silver typed tables: parse the payload of 6 event types with explicit schemas.

lake.silver.{push,pull_request,issues,issue_comment,fork,watch}_events. Each table repeats the
common columns (event_id, created_at, event_date, actor_*, is_bot, repo_*) so analyses do not
need a join back to silver.events. Same day logic and idempotency as jobs/silver/events.py.

  spark-submit jobs/silver/typed.py --start 2025-03-03 [--end 2025-03-09] [--tables push,fork]
"""
from pyspark.sql import functions as F

from common.dates import date_range_args, days
from common.runlog import JobRun, last_added_records
from common.session import get_spark
from silver import schemas as S
from silver.events import bronze_day, with_common

COMMON = ["event_id", "created_at", "event_date", "actor_id", "actor_login", "is_bot",
          "repo_id", "repo_name"]

ts = F.to_timestamp

NAMES = ["push", "pull_request", "issues", "issue_comment", "fork", "watch"]


def tables():
    """table -> (event_type, payload schema, columns extracted from the parsed struct "p").
    Built lazily: Column objects need an active SparkContext."""
    return {
        "push": ("PushEvent", S.PUSH, [
            F.col("p.push_id"), F.col("p.ref"), F.col("p.head"), F.col("p.before"),
            F.col("p.size"), F.col("p.distinct_size")]),
        "pull_request": ("PullRequestEvent", S.PULL_REQUEST, [
            F.col("p.action"), F.col("p.number").alias("pr_number"), F.col("p.pull_request.id").alias("pr_id"),
            F.col("p.pull_request.state").alias("pr_state"), F.col("p.pull_request.merged").alias("merged"),
            F.col("p.pull_request.draft").alias("draft"),
            ts("p.pull_request.created_at").alias("pr_created_at"),
            ts("p.pull_request.closed_at").alias("pr_closed_at"),
            ts("p.pull_request.merged_at").alias("merged_at"),
            F.col("p.pull_request.additions").alias("additions"),
            F.col("p.pull_request.deletions").alias("deletions"),
            F.col("p.pull_request.changed_files").alias("changed_files"),
            F.col("p.pull_request.commits").alias("commits"),
            F.col("p.pull_request.base.repo.id").alias("base_repo_id")]),
        "issues": ("IssuesEvent", S.ISSUES, [
            F.col("p.action"), F.col("p.issue.id").alias("issue_id"), F.col("p.issue.number").alias("issue_number"),
            F.col("p.issue.state").alias("issue_state"),
            ts("p.issue.created_at").alias("issue_created_at"), ts("p.issue.closed_at").alias("issue_closed_at"),
            F.col("p.issue.comments").alias("comments"),
            F.transform("p.issue.labels", lambda l: l["name"]).alias("labels")]),
        "issue_comment": ("IssueCommentEvent", S.ISSUE_COMMENT, [
            F.col("p.action"), F.col("p.issue.id").alias("issue_id"), F.col("p.issue.number").alias("issue_number"),
            F.col("p.issue.pull_request").isNotNull().alias("is_pr_comment"),
            F.col("p.comment.id").alias("comment_id")]),
        "fork": ("ForkEvent", S.FORK, [
            F.col("p.forkee.id").alias("forkee_id"), F.col("p.forkee.full_name").alias("forkee_full_name")]),
        "watch": ("WatchEvent", S.WATCH, [F.col("p.action")]),
    }


def main():
    p = date_range_args(__doc__)
    p.add_argument("--tables", default=",".join(NAMES))
    args = p.parse_args()
    names = args.tables.split(",")

    spark = get_spark("silver-typed")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")

    specs = tables()
    with JobRun(spark, "silver.typed", vars(args)) as run:
        notes = []
        for d in days(args.start, args.end):
            for name in names:
                etype, schema, extract = specs[name]
                df = (with_common(bronze_day(spark, d).where(F.col("event_type") == etype))
                      .dropDuplicates(["event_id"])
                      .withColumn("p", F.from_json("payload", schema))
                      .select(*COMMON, *extract))
                table = f"lake.silver.{name}_events"
                if not spark.catalog.tableExists(table):
                    (df.limit(0).writeTo(table).using("iceberg")
                       .partitionedBy(F.days("created_at"))
                       .tableProperty("write.parquet.compression-codec", "zstd")
                       .tableProperty("write.target-file-size-bytes", "268435456")
                       .create())
                df.writeTo(table).overwritePartitions()
                n = last_added_records(spark, table)
                print(f"TYPED {d} {table} rows={n}", flush=True)
                notes.append(f"{d}:{name}={n}")
                run.rows_out += n
        run.note = " ".join(notes)


if __name__ == "__main__":
    main()
