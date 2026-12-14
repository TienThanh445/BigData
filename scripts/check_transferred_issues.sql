-- Issues counted as "opened" in March 2025 that were really transferred from another repo.
-- A transferred issue arrives as IssuesEvent action=opened, but keeps its original created_at.
-- Run: trino < scripts/check_transferred_issues.sql > docs/data/transferred_issues.txt
-- Used by docs/data/analytics-check.md (A8, A9b).

-- 1. Session moved its issues twice on 2025-03-20: oxen-io/session-desktop -> oxen-io/session-desktop-temp
--    -> session-foundation/session-desktop. Same issue creation dates (2018-12 .. 2025-03-11) in both bursts.
SELECT repo_name, event_date, count(*) AS opened, count(DISTINCT actor_login) AS actors,
       min(issue_created_at) AS min_issue_created, max(issue_created_at) AS max_issue_created,
       min(created_at) AS first_event, max(created_at) AS last_event
FROM lake.silver.issues_events
WHERE action = 'opened' AND repo_name IN ('session-foundation/session-desktop', 'oxen-io/session-desktop-temp')
GROUP BY 1, 2 HAVING count(*) > 20 ORDER BY first_event;

-- 2. All repos, IRR72 window (issues opened 03-03 .. 03-20, not by bots):
--    "opened" events whose issue was created more than a day before the event.
SELECT count(*) AS opened,
       count_if(issue_created_at < created_at - INTERVAL '1' DAY) AS created_earlier,
       count(DISTINCT CASE WHEN issue_created_at < created_at - INTERVAL '1' DAY THEN repo_name END) AS repos
FROM lake.silver.issues_events
WHERE action = 'opened' AND NOT is_bot AND event_date BETWEEN DATE '2025-03-03' AND DATE '2025-03-20';

SELECT repo_name, count(*) AS created_earlier
FROM lake.silver.issues_events
WHERE action = 'opened' AND NOT is_bot AND event_date BETWEEN DATE '2025-03-03' AND DATE '2025-03-20'
  AND issue_created_at < created_at - INTERVAL '1' DAY
GROUP BY 1 ORDER BY 2 DESC LIMIT 8;

-- 3. Effect on the 5,231 eligible repos of A9 (gold.community_metric).
WITH t AS (
  SELECT repo_id, count(*) AS transferred
  FROM lake.silver.issues_events
  WHERE action = 'opened' AND NOT is_bot AND event_date BETWEEN DATE '2025-03-03' AND DATE '2025-03-20'
    AND issue_created_at < created_at - INTERVAL '1' DAY
  GROUP BY 1)
SELECT count(*) AS eligible_repos, count(t.repo_id) AS with_transferred,
       sum(coalesce(t.transferred, 0)) AS transferred_issues, sum(m.issues_opened) AS issues,
       count_if(t.transferred >= 0.5 * m.issues_opened) AS half_or_more_transferred
FROM lake.gold.community_metric m LEFT JOIN t ON t.repo_id = m.repo_id
WHERE m.eligible;
