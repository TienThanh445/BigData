-- Per-day consistency check across bronze, silver and typed tables (Trino).
-- Usage (from WSL, repo root; replace the date in the 3 places):
--   kubectl -n serving exec -i deploy/trino-coordinator -- trino --output-format=ALIGNED < scripts/check_day.sql
-- 1) bronze rows vs silver rows (difference = duplicate event_id removed)
SELECT 'bronze' AS layer, count(*) AS n FROM lake.bronze.gh_events WHERE source_date = DATE '2025-03-12'
UNION ALL
SELECT 'silver', count(*) FROM lake.silver.events WHERE event_date = DATE '2025-03-12';

-- 2) silver.events count per type vs the typed table (must be equal)
WITH s AS (
  SELECT event_type, count(*) AS silver_n FROM lake.silver.events
  WHERE event_date = DATE '2025-03-12' GROUP BY 1),
t AS (
  SELECT 'PushEvent' AS event_type, count(*) AS typed_n, count_if(push_id IS NULL) AS key_nulls FROM lake.silver.push_events WHERE event_date = DATE '2025-03-12'
  UNION ALL SELECT 'PullRequestEvent', count(*), count_if(pr_id IS NULL) FROM lake.silver.pull_request_events WHERE event_date = DATE '2025-03-12'
  UNION ALL SELECT 'IssuesEvent', count(*), count_if(issue_id IS NULL) FROM lake.silver.issues_events WHERE event_date = DATE '2025-03-12'
  UNION ALL SELECT 'IssueCommentEvent', count(*), count_if(comment_id IS NULL) FROM lake.silver.issue_comment_events WHERE event_date = DATE '2025-03-12'
  UNION ALL SELECT 'ForkEvent', count(*), count_if(forkee_id IS NULL) FROM lake.silver.fork_events WHERE event_date = DATE '2025-03-12'
  UNION ALL SELECT 'WatchEvent', count(*), count_if(action IS NULL) FROM lake.silver.watch_events WHERE event_date = DATE '2025-03-12')
SELECT s.event_type, s.silver_n, t.typed_n, t.key_nulls,
       CASE WHEN s.silver_n = t.typed_n THEN 'OK' ELSE 'MISMATCH' END AS check
FROM s JOIN t ON s.event_type = t.event_type ORDER BY s.silver_n DESC;
