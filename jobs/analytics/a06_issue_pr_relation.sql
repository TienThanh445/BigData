-- A6. Issues vs pull requests (full scan of issues_events, pull_request_events,
-- issue_comment_events): volumes and ratio, per-repo PR/issue ratio, time from issue creation
-- to close, and how much discussion happens on PRs vs on issues.
WITH i AS (
  SELECT count_if(action = 'opened') AS issues_opened,
         count_if(action = 'closed') AS issues_closed,
         approx_percentile(CASE WHEN action = 'closed' THEN
             date_diff('minute', issue_created_at, issue_closed_at) / 60e0 END, ARRAY[0.5, 0.9]) AS close_h,
         count_if(action = 'closed' AND issue_created_at >= TIMESTAMP '2025-03-03 00:00:00 UTC')
           AS closed_created_in_range
  FROM lake.silver.issues_events),
p AS (SELECT count_if(action = 'opened') AS prs_opened FROM lake.silver.pull_request_events),
c AS (SELECT count(*) AS comments, count_if(is_pr_comment) AS pr_comments
      FROM lake.silver.issue_comment_events),
rr AS (  -- repos with >= 10 opened issues and >= 10 opened PRs over the 21 days
  SELECT count(*) AS repos, approx_percentile(1e0 * prs / issues, 0.5) AS median_ratio
  FROM (SELECT repo_id, sum(prs_opened) AS prs, sum(issues_opened) AS issues
        FROM lake.gold.repo_daily_activity GROUP BY repo_id)
  WHERE prs >= 10 AND issues >= 10)
SELECT issues_opened, prs_opened, round(1e0 * prs_opened / issues_opened, 2) AS prs_per_issue,
       rr.repos AS repos_ge10_both, round(rr.median_ratio, 2) AS median_repo_prs_per_issue,
       issues_closed, round(close_h[1], 1) AS median_close_hours, round(close_h[2], 1) AS p90_close_hours,
       round(100e0 * closed_created_in_range / issues_closed, 1) AS pct_closed_created_in_period,
       comments, round(100e0 * pr_comments / comments, 1) AS pct_comments_on_prs
FROM i, p, c, rr;
