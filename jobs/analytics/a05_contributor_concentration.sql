-- A5. Contributor concentration per repository: share of the top contributor, HHI and Gini of
-- contribution events per actor. Contribution = push, PR, PR review/review comment, issue, issue
-- comment, commit comment (stars/forks/create/delete excluded); human actors only; repos with
-- >= 20 distinct contributors over the 21 days.
-- Output: summary per repo-size bucket (full scan of silver.events).
-- Gini for counts sorted ascending x_1..x_k:  G = 2 * sum(i * x_i) / (k * sum(x)) - (k + 1) / k
WITH c AS (
  SELECT repo_id, actor_id, count(*) AS n
  FROM lake.silver.events
  WHERE NOT is_bot AND event_type IN ('PushEvent','PullRequestEvent','PullRequestReviewEvent',
                        'PullRequestReviewCommentEvent','IssuesEvent','IssueCommentEvent',
                        'CommitCommentEvent')
  GROUP BY 1, 2),
big AS (SELECT repo_id FROM c GROUP BY repo_id HAVING count(*) >= 20),
r AS (
  SELECT c.repo_id, c.n,
         row_number() OVER (PARTITION BY c.repo_id ORDER BY c.n) AS i,
         count(*) OVER (PARTITION BY c.repo_id) AS k,
         sum(c.n) OVER (PARTITION BY c.repo_id) AS s
  FROM c JOIN big ON big.repo_id = c.repo_id),
g AS (
  SELECT repo_id, max(k) AS actors, max(s) AS events,
         1e0 * max(n) / max(s) AS top1_share,
         sum(power(1e0 * n / s, 2)) AS hhi,
         2e0 * sum(i * n) / (max(k) * max(s)) - (max(k) + 1e0) / max(k) AS gini
  FROM r GROUP BY repo_id)
SELECT CASE WHEN actors < 50 THEN '1) 20-49' WHEN actors < 100 THEN '2) 50-99'
            WHEN actors < 500 THEN '3) 100-499' ELSE '4) 500+' END AS repo_actors,
       count(*) AS repos,
       round(approx_percentile(gini, 0.5), 3) AS median_gini,
       round(approx_percentile(top1_share, 0.5), 3) AS median_top1_share,
       round(approx_percentile(hhi, 0.5), 4) AS median_hhi,
       round(100e0 * count_if(top1_share >= 0.5) / count(*), 1) AS pct_top1_ge_50
FROM g GROUP BY 1 ORDER BY 1;
