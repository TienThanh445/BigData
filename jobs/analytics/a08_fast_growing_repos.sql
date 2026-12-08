-- A8. Repositories with abnormally fast growth: highest z-score of daily distinct human actors
-- against their own previous 7 days (gold.repo_growth_daily: days 2025-03-10..23, >= 10 actors).
--   z = (x - mean_7d) / (std_7d + 1), days without activity count as 0.
-- One row per repo (its best day), with what the activity was on that day (stars, forks, pushes,
-- PRs). Repos with no activity at all in the previous 7 days are listed by A8b.
WITH best AS (
  SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY repo_id ORDER BY z DESC) AS rn
                 FROM lake.gold.repo_growth_daily WHERE NOT is_new) t
  WHERE rn = 1)
SELECT b.repo_name, b.event_date AS peak_day, b.human_actors, round(b.base_mean, 1) AS base_mean,
       round(b.base_std, 1) AS base_std, round(b.z, 1) AS z,
       a.events, a.stars, a.forks, a.pushes, a.prs_opened, a.issues_opened
FROM best b
JOIN lake.gold.repo_daily_activity a ON a.repo_id = b.repo_id AND a.event_date = b.event_date
ORDER BY b.z DESC
LIMIT 25;
