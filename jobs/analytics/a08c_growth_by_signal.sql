-- A8c. A8 split by kind of activity. A8 ranks repos by distinct human actors of any event type, and most of
-- its top repos are star waves (WatchEvent). Here the same z-score (vs. the repo's own previous 7 days,
-- days without activity = 0, z = (x - mean) / (std + 1)) is computed separately for
--   contributors: distinct human actors who push, open/review/comment PRs, open/comment issues;
--   stargazers:   distinct human actors who star (WatchEvent).
-- Days 2025-03-10..23 (7 days of history), value >= 10 that day, and some activity of the same signal in
-- the previous 7 days (as A8: repos with none are "new", listed by A8b). One row per repo (its best day),
-- top 15 per signal; other_value is the other signal on the same day. One full scan of lake.silver.events.
WITH d AS (
  SELECT repo_id, event_date, arbitrary(repo_name) AS repo_name,
         count(DISTINCT actor_id) FILTER (WHERE event_type <> 'WatchEvent') AS contributors,
         count(DISTINCT actor_id) FILTER (WHERE event_type = 'WatchEvent')  AS stargazers
  FROM lake.silver.events
  WHERE NOT is_bot
    AND event_type IN ('PushEvent', 'PullRequestEvent', 'PullRequestReviewEvent',
                       'PullRequestReviewCommentEvent', 'IssuesEvent', 'IssueCommentEvent', 'WatchEvent')
  GROUP BY repo_id, event_date),
s AS (  -- one row per (repo, day, signal); UNNEST instead of UNION ALL so silver.events is scanned once
  SELECT t.signal, d.repo_id, d.repo_name, d.event_date, t.v, t.other_value
  FROM d CROSS JOIN UNNEST(ARRAY['contributors', 'stargazers'], ARRAY[d.contributors, d.stargazers],
                           ARRAY[d.stargazers, d.contributors]) AS t(signal, v, other_value)),
x AS (
  SELECT *, date_diff('day', DATE '2025-03-03', event_date) AS dn FROM s WHERE v > 0),
b AS (
  SELECT *, sum(v) OVER w AS base_sum, sum(v * v) OVER w AS base_sumsq
  FROM x
  WINDOW w AS (PARTITION BY signal, repo_id ORDER BY dn RANGE BETWEEN 7 PRECEDING AND 1 PRECEDING)),
z AS (
  SELECT signal, repo_name, event_date, v, other_value,
         coalesce(base_sum, 0) / 7.0 AS base_mean,
         sqrt(greatest(coalesce(base_sumsq, 0) / 7.0 - power(coalesce(base_sum, 0) / 7.0, 2), 0)) AS base_std,
         repo_id
  FROM b WHERE dn >= 7 AND v >= 10 AND base_sum IS NOT NULL),
best AS (
  SELECT *, (v - base_mean) / (base_std + 1) AS z,
         row_number() OVER (PARTITION BY signal, repo_id ORDER BY (v - base_mean) / (base_std + 1) DESC) AS rn
  FROM z),
ranked AS (
  SELECT *, row_number() OVER (PARTITION BY signal ORDER BY z DESC) AS rk FROM best WHERE rn = 1)
SELECT signal, rk, repo_name, event_date AS peak_day, v AS value, round(base_mean, 1) AS base_mean,
       round(z, 1) AS z, other_value
FROM ranked WHERE rk <= 15
ORDER BY signal, rk;
