-- Full-range consistency check after backfill (Trino).
--   kubectl -n serving exec -i deploy/trino-coordinator -- trino --output-format=ALIGNED < scripts/check_backfill.sql
-- Manifest totals per day come from: bash scripts/check_ingest.sh 2025-03-03 2025-03-23

-- 1) Per day: bronze rows (by raw day), quarantine, silver rows (by created_at day), typed total
WITH b AS (SELECT source_date AS d, count(*) AS bronze FROM lake.bronze.gh_events GROUP BY 1),
q AS (SELECT source_date AS d, count(*) AS quarantine FROM lake.bronze.quarantine GROUP BY 1),
s AS (SELECT event_date AS d, count(*) AS silver,
             count_if(event_type IN ('PushEvent','PullRequestEvent','IssuesEvent',
                                     'IssueCommentEvent','ForkEvent','WatchEvent')) AS silver_6types
      FROM lake.silver.events GROUP BY 1),
t AS (SELECT d, sum(n) AS typed FROM (
        SELECT event_date AS d, count(*) AS n FROM lake.silver.push_events GROUP BY 1
        UNION ALL SELECT event_date, count(*) FROM lake.silver.pull_request_events GROUP BY 1
        UNION ALL SELECT event_date, count(*) FROM lake.silver.issues_events GROUP BY 1
        UNION ALL SELECT event_date, count(*) FROM lake.silver.issue_comment_events GROUP BY 1
        UNION ALL SELECT event_date, count(*) FROM lake.silver.fork_events GROUP BY 1
        UNION ALL SELECT event_date, count(*) FROM lake.silver.watch_events GROUP BY 1) GROUP BY 1)
SELECT coalesce(b.d, s.d) AS day, b.bronze, coalesce(q.quarantine, 0) AS quarantine,
       s.silver, b.bronze - s.silver AS bronze_minus_silver, s.silver_6types, t.typed,
       CASE WHEN s.silver_6types = t.typed THEN 'OK' ELSE 'MISMATCH' END AS typed_check
FROM b FULL JOIN s ON b.d = s.d LEFT JOIN q ON q.d = b.d LEFT JOIN t ON t.d = s.d
ORDER BY 1;

-- 2) Totals
SELECT (SELECT count(*) FROM lake.bronze.gh_events) AS bronze_total,
       (SELECT count(*) FROM lake.bronze.quarantine) AS quarantine_total,
       (SELECT count(*) FROM lake.silver.events) AS silver_total;

-- 3) Bronze events whose created_at falls outside the raw file's day (data-quality metric)
SELECT count_if(CAST(created_at AS date) <> source_date) AS out_of_day_events
FROM lake.bronze.gh_events;

-- 4) Storage per table
SELECT 'bronze.gh_events' AS t, count(*) AS files, round(sum(file_size_in_bytes) / 1e9, 2) AS gb FROM lake.bronze."gh_events$files"
UNION ALL SELECT 'silver.events', count(*), round(sum(file_size_in_bytes) / 1e9, 2) FROM lake.silver."events$files"
UNION ALL SELECT 'silver.push_events', count(*), round(sum(file_size_in_bytes) / 1e9, 2) FROM lake.silver."push_events$files"
UNION ALL SELECT 'silver.pull_request_events', count(*), round(sum(file_size_in_bytes) / 1e9, 2) FROM lake.silver."pull_request_events$files"
UNION ALL SELECT 'silver.issues_events', count(*), round(sum(file_size_in_bytes) / 1e9, 2) FROM lake.silver."issues_events$files"
UNION ALL SELECT 'silver.issue_comment_events', count(*), round(sum(file_size_in_bytes) / 1e9, 2) FROM lake.silver."issue_comment_events$files"
UNION ALL SELECT 'silver.fork_events', count(*), round(sum(file_size_in_bytes) / 1e9, 2) FROM lake.silver."fork_events$files"
UNION ALL SELECT 'silver.watch_events', count(*), round(sum(file_size_in_bytes) / 1e9, 2) FROM lake.silver."watch_events$files";

-- 5) Job durations of the full 21-day backfill (a single day is ~6M rows, so rows_out > 50M
--    keeps only the full-range runs; later one-day reruns and experiments do not show up here)
SELECT job, round(duration_s / 60, 1) AS minutes, rows_in, rows_out, executors, status
FROM lake.ops.job_runs
WHERE job IN ('bronze.load_day', 'silver.events', 'silver.typed') AND rows_out > 50000000
ORDER BY started_at DESC;
