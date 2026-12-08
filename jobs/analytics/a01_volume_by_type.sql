-- A1. Event volume per type and active repositories per week (full scan of silver.events).
-- Rows with event_type = 'ALL' are the weekly totals.
WITH t AS (
  SELECT week, event_type, count(*) AS events, count(DISTINCT repo_id) AS active_repos
  FROM (SELECT CAST(date_trunc('week', created_at) AS date) AS week, event_type, repo_id
        FROM lake.silver.events)
  GROUP BY GROUPING SETS ((week, event_type), (week)))
SELECT week, coalesce(event_type, 'ALL') AS event_type, events,
       round(100e0 * events / max(CASE WHEN event_type IS NULL THEN events END) OVER (PARTITION BY week), 2)
         AS pct_of_week,
       active_repos
FROM t
ORDER BY week, events DESC;
