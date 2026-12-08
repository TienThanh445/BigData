"""Gold tables for the dashboard and for analyses A4, A8, A9 (full rebuild from silver).

  spark-submit jobs/gold/build.py [--tables daily_summary,event_type_hourly,...] [--min-actors 10]

Tables (all in lake.gold, rebuilt with CREATE OR REPLACE so a rerun gives the same result):
  daily_summary        one row per day: events, bot share, active repos, distinct actors
  event_type_hourly    events per UTC hour x event type (time-series and heatmap charts)
  repo_daily_activity  one row per (day, repo): events by type, PRs opened/merged, issues
                       opened/closed, stars, forks, distinct (human) actors
  repo_growth_daily    z-score of a repo's daily distinct human actors vs. its previous 7 days
  issue_response       one row per issue opened by a human: first response by another human
  community_metric     per repo: 72-hour issue response rate (the group's community metric)

Why a 7-day daily baseline instead of 8 weeks: the dataset covers 3 weeks (2025-03-03..23).
"""
import argparse

from common.runlog import JobRun, last_added_records
from common.session import get_spark

TABLES = {}


def table(fn):
    TABLES[fn.__name__] = fn
    return fn


@table
def daily_summary(p):
    return """
    SELECT event_date,
           count(*)                                         AS events,
           count_if(is_bot)                                 AS bot_events,
           count(DISTINCT repo_id)                          AS active_repos,
           count(DISTINCT actor_id)                         AS actors,
           count(DISTINCT CASE WHEN NOT is_bot THEN actor_id END) AS human_actors,
           count(DISTINCT CASE WHEN is_bot THEN actor_id END)     AS bot_actors
    FROM lake.silver.events GROUP BY event_date"""


@table
def event_type_hourly(p):
    return """
    SELECT date_trunc('HOUR', created_at) AS hour_ts, event_date, event_hour,
           dayofweek(event_date) AS dow_sun1,  -- Spark: 1 = Sunday ... 7 = Saturday
           event_type, count(*) AS events, count_if(is_bot) AS bot_events
    FROM lake.silver.events GROUP BY 1, 2, 3, 4, 5"""


@table
def repo_daily_activity(p):
    return """
    WITH e AS (
      SELECT event_date, repo_id, max_by(repo_name, created_at) AS repo_name,
             count(*) AS events,
             count_if(event_type = 'PushEvent')        AS pushes,
             count_if(event_type = 'PullRequestEvent') AS pr_events,
             count_if(event_type = 'IssuesEvent')      AS issue_events,
             count_if(event_type = 'IssueCommentEvent') AS issue_comments,
             count_if(event_type = 'WatchEvent')       AS stars,
             count_if(event_type = 'ForkEvent')        AS forks,
             count(DISTINCT actor_id)                  AS actors,
             count(DISTINCT CASE WHEN NOT is_bot THEN actor_id END) AS human_actors
      FROM lake.silver.events GROUP BY event_date, repo_id),
    pr AS (
      SELECT event_date, repo_id,
             count_if(action = 'opened')                AS prs_opened,
             count_if(action = 'closed' AND merged)     AS prs_merged,
             count_if(action = 'closed' AND NOT merged) AS prs_closed_unmerged
      FROM lake.silver.pull_request_events GROUP BY event_date, repo_id),
    iss AS (
      SELECT event_date, repo_id,
             count_if(action = 'opened') AS issues_opened,
             count_if(action = 'closed') AS issues_closed
      FROM lake.silver.issues_events GROUP BY event_date, repo_id)
    SELECT e.*,
           coalesce(pr.prs_opened, 0) AS prs_opened, coalesce(pr.prs_merged, 0) AS prs_merged,
           coalesce(pr.prs_closed_unmerged, 0) AS prs_closed_unmerged,
           coalesce(iss.issues_opened, 0) AS issues_opened, coalesce(iss.issues_closed, 0) AS issues_closed
    FROM e
    LEFT JOIN pr  ON pr.event_date = e.event_date AND pr.repo_id = e.repo_id
    LEFT JOIN iss ON iss.event_date = e.event_date AND iss.repo_id = e.repo_id"""


@table
def repo_growth_daily(p):
    # Days without activity count as 0: the baseline is a RANGE frame over day numbers, divided
    # by 7, so missing days need no dense (repo x day) grid. Population std; +1 avoids /0.
    return f"""
    WITH x AS (
      SELECT event_date, repo_id, repo_name, events, human_actors,
             datediff(event_date, (SELECT min(event_date) FROM lake.gold.repo_daily_activity)) AS d
      FROM lake.gold.repo_daily_activity),
    b AS (
      SELECT *,
             sum(human_actors) OVER w                      AS base_sum,
             sum(human_actors * human_actors) OVER w       AS base_sumsq
      FROM x
      WINDOW w AS (PARTITION BY repo_id ORDER BY d RANGE BETWEEN 7 PRECEDING AND 1 PRECEDING)),
    z AS (
      SELECT event_date, repo_id, repo_name, events, human_actors,
             coalesce(base_sum, 0) / 7.0 AS base_mean,
             sqrt(greatest(coalesce(base_sumsq, 0) / 7.0 - power(coalesce(base_sum, 0) / 7.0, 2), 0)) AS base_std,
             base_sum IS NULL AS is_new
      FROM b
      WHERE d >= 7 AND human_actors >= {p.min_actors})
    SELECT *, (human_actors - base_mean) / (base_std + 1) AS z,
           rank() OVER (PARTITION BY event_date, is_new
                        ORDER BY (human_actors - base_mean) / (base_std + 1) DESC) AS rank_in_day
    FROM z"""


@table
def issue_response(p):
    # Issues opened by a human, early enough that 72 h are fully observed before the data ends.
    # Response = first comment on the issue (not on a PR) or close event by another human.
    return """
    WITH bounds AS (SELECT date_sub(max(event_date), 2) AS cutoff FROM lake.silver.issues_events),
    opened AS (
      SELECT repo_id, repo_name, issue_id, issue_number, actor_id AS opener, created_at AS opened_at
      FROM lake.silver.issues_events, bounds
      WHERE action = 'opened' AND NOT is_bot AND event_date < cutoff),
    resp AS (
      SELECT repo_id, issue_number, actor_id, created_at FROM lake.silver.issue_comment_events
      WHERE action = 'created' AND NOT is_pr_comment AND NOT is_bot
      UNION ALL
      SELECT repo_id, issue_number, actor_id, created_at FROM lake.silver.issues_events
      WHERE action = 'closed' AND NOT is_bot),
    f AS (
      SELECT o.repo_id, o.repo_name, o.issue_id, o.issue_number, o.opener, o.opened_at,
             min(r.created_at) AS first_response_at
      FROM opened o
      LEFT JOIN resp r ON r.repo_id = o.repo_id AND r.issue_number = o.issue_number
                      AND r.actor_id <> o.opener AND r.created_at >= o.opened_at
      GROUP BY o.repo_id, o.repo_name, o.issue_id, o.issue_number, o.opener, o.opened_at)
    SELECT *, (unix_timestamp(first_response_at) - unix_timestamp(opened_at)) / 3600.0 AS response_hours,
           coalesce((unix_timestamp(first_response_at) - unix_timestamp(opened_at)) <= 72 * 3600, false)
             AS responded_72h
    FROM f"""


@table
def community_metric(p):
    # eligible: a real community, not an automated issue feed (uptime monitors, crash reporters,
    # test accounts open thousands of issues from one non-[bot] account): >= 5 distinct openers
    # and no opener with more than half of the repo's issues.
    return f"""
    WITH o AS (SELECT repo_id, opener, count(*) AS n FROM lake.gold.issue_response GROUP BY repo_id, opener),
    s AS (SELECT repo_id, count(*) AS distinct_openers, max(n) / sum(n) AS top_opener_share
          FROM o GROUP BY repo_id),
    m AS (
      SELECT repo_id, max_by(repo_name, opened_at) AS repo_name,
             count(*) AS issues_opened,
             count_if(responded_72h) AS responded_72h,
             round(count_if(responded_72h) / count(*), 4) AS response_rate_72h,
             percentile_approx(CASE WHEN responded_72h THEN response_hours END, 0.5) AS median_hours_responded
      FROM lake.gold.issue_response
      GROUP BY repo_id HAVING count(*) >= {p.min_issues})
    SELECT m.*, s.distinct_openers, round(s.top_opener_share, 4) AS top_opener_share,
           s.distinct_openers >= 5 AND s.top_opener_share <= 0.5 AS eligible
    FROM m JOIN s ON s.repo_id = m.repo_id"""


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--tables", default=",".join(TABLES))
    ap.add_argument("--min-actors", type=int, default=10,
                    help="repo_growth_daily: minimum distinct human actors on the day")
    ap.add_argument("--min-issues", type=int, default=10,
                    help="community_metric: minimum human-opened issues per repo")
    args = ap.parse_args()

    spark = get_spark("gold-build")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.gold")
    with JobRun(spark, "gold.build", vars(args)) as run:
        notes = []
        for name in args.tables.split(","):  # order matters: later tables read earlier ones
            t = f"lake.gold.{name}"
            spark.sql(f"CREATE OR REPLACE TABLE {t} USING iceberg "
                      "TBLPROPERTIES ('write.parquet.compression-codec'='zstd') "
                      f"AS {TABLES[name](args)}")
            n = last_added_records(spark, t)
            print(f"GOLD {t} rows={n}", flush=True)
            notes.append(f"{name}={n}")
            run.rows_out += n
        run.note = " ".join(notes)


if __name__ == "__main__":
    main()
