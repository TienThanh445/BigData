-- A3. Push / issue / PR / fork patterns per week: PRs opened vs merged vs closed without merge,
-- merge rate, and pushes / issue events / forks per opened PR
-- (full scan of pull_request_events and silver.events).
WITH pr AS (
  SELECT CAST(date_trunc('week', created_at) AS date) AS week,
         count_if(action = 'opened')                AS prs_opened,
         count_if(action = 'closed' AND merged)     AS prs_merged,
         count_if(action = 'closed' AND NOT merged) AS prs_closed_unmerged,
         count_if(action = 'reopened')              AS prs_reopened
  FROM lake.silver.pull_request_events GROUP BY 1),
ev AS (
  SELECT CAST(date_trunc('week', created_at) AS date) AS week,
         count_if(event_type = 'PushEvent')   AS pushes,
         count_if(event_type = 'IssuesEvent') AS issue_events,
         count_if(event_type = 'ForkEvent')   AS forks
  FROM lake.silver.events GROUP BY 1)
SELECT pr.week, prs_opened, prs_merged, prs_closed_unmerged, prs_reopened,
       round(100e0 * prs_merged / (prs_merged + prs_closed_unmerged), 1) AS merge_rate_pct,
       round(1e0 * pushes / prs_opened, 1) AS pushes_per_pr,
       round(1e0 * issue_events / prs_opened, 2) AS issue_events_per_pr,
       round(1e0 * forks / prs_opened, 2) AS forks_per_pr
FROM pr JOIN ev ON ev.week = pr.week
ORDER BY pr.week;
