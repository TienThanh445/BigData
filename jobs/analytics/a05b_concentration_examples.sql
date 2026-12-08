-- A5b. Examples for A5: the 15 repos with the most distinct human contributors (same contribution
-- event types as A5) and their concentration.
WITH c AS (
  SELECT repo_id, actor_id, count(*) AS n
  FROM lake.silver.events
  WHERE NOT is_bot AND event_type IN ('PushEvent','PullRequestEvent','PullRequestReviewEvent',
                        'PullRequestReviewCommentEvent','IssuesEvent','IssueCommentEvent',
                        'CommitCommentEvent')
  GROUP BY 1, 2),
top AS (SELECT repo_id, count(*) AS k FROM c GROUP BY repo_id ORDER BY count(*) DESC LIMIT 15),
r AS (
  SELECT c.repo_id, c.n, top.k,
         row_number() OVER (PARTITION BY c.repo_id ORDER BY c.n) AS i,
         sum(c.n) OVER (PARTITION BY c.repo_id) AS s
  FROM c JOIN top ON top.repo_id = c.repo_id),
g AS (
  SELECT repo_id, max(k) AS actors, max(s) AS events,
         round(1e0 * max(n) / max(s), 3) AS top1_share,
         round(sum(power(1e0 * n / s, 2)), 4) AS hhi,
         round(2e0 * sum(i * n) / (max(k) * max(s)) - (max(k) + 1e0) / max(k), 3) AS gini
  FROM r GROUP BY repo_id),
names AS (SELECT repo_id, max_by(repo_name, event_date) AS repo_name
          FROM lake.gold.repo_daily_activity GROUP BY repo_id)
SELECT names.repo_name, g.actors, g.events, g.top1_share, g.hhi, g.gini
FROM g JOIN names ON names.repo_id = g.repo_id
ORDER BY g.actors DESC;
