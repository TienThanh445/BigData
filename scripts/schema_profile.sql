-- Schema profile of the loaded data (2025-03-03..23): presence / null rate of every column we
-- keep, value domains of `action`, and checks of conditional fields. Used by docs/event-schema.md.
--   kubectl -n serving exec -i deploy/trino-coordinator -- trino --output-format=ALIGNED \
--     < scripts/schema_profile.sql 2>/dev/null > docs/data/schema_profile_2025-03.txt
-- About 2-3 minutes (Trino 1 pod). Percentages are of the rows of the table.

-- 1) Envelope (bronze, all 117.7M rows): null rate of each envelope column
SELECT count(*) AS events,
       round(100e0 * count_if(event_id IS NULL) / count(*), 4)    AS pct_null_id,
       round(100e0 * count_if(event_type IS NULL) / count(*), 4)  AS pct_null_type,
       round(100e0 * count_if(created_at IS NULL) / count(*), 4)  AS pct_null_created_at,
       round(100e0 * count_if(actor_id IS NULL) / count(*), 4)    AS pct_null_actor_id,
       round(100e0 * count_if(actor_login IS NULL) / count(*), 4) AS pct_null_actor_login,
       round(100e0 * count_if(repo_id IS NULL) / count(*), 4)     AS pct_null_repo_id,
       round(100e0 * count_if(repo_name IS NULL) / count(*), 4)   AS pct_null_repo_name,
       round(100e0 * count_if(org_id IS NULL) / count(*), 2)      AS pct_no_org,
       round(100e0 * count_if(public IS NULL) / count(*), 4)      AS pct_null_public,
       count_if(NOT public)                                       AS not_public,
       round(100e0 * count_if(payload IS NULL) / count(*), 4)     AS pct_null_payload
FROM lake.bronze.gh_events;

-- 2) Event types (silver, after dedup): volume, share, bot share, and which silver table holds them
SELECT event_type, count(*) AS events, round(100e0 * count(*) / sum(count(*)) OVER (), 2) AS pct,
       round(100e0 * count_if(is_bot) / count(*), 1) AS pct_bot,
       CASE event_type WHEN 'PushEvent' THEN 'push_events'
                       WHEN 'PullRequestEvent' THEN 'pull_request_events'
                       WHEN 'IssuesEvent' THEN 'issues_events'
                       WHEN 'IssueCommentEvent' THEN 'issue_comment_events'
                       WHEN 'ForkEvent' THEN 'fork_events'
                       WHEN 'WatchEvent' THEN 'watch_events'
                       ELSE '(events only; payload in bronze)' END AS typed_table
FROM lake.silver.events GROUP BY event_type ORDER BY events DESC;

-- 3) Typed tables: null rate (%) of every payload column
SELECT 'push_events' AS t, count(*) AS rows_,
       round(100e0 * count_if(push_id IS NULL) / count(*), 3) AS push_id,
       round(100e0 * count_if(ref IS NULL) / count(*), 3) AS ref,
       round(100e0 * count_if(head IS NULL) / count(*), 3) AS head,
       round(100e0 * count_if(before IS NULL) / count(*), 3) AS before,
       round(100e0 * count_if(size IS NULL) / count(*), 3) AS size,
       round(100e0 * count_if(distinct_size IS NULL) / count(*), 3) AS distinct_size,
       round(avg(size), 2) AS avg_size, max(size) AS max_size,
       round(100e0 * count_if(ref LIKE 'refs/heads/%') / count(*), 2) AS pct_branch_ref
FROM lake.silver.push_events;

SELECT 'pull_request_events' AS t, count(*) AS rows_,
       round(100e0 * count_if(action IS NULL) / count(*), 3) AS action,
       round(100e0 * count_if(pr_number IS NULL) / count(*), 3) AS pr_number,
       round(100e0 * count_if(pr_id IS NULL) / count(*), 3) AS pr_id,
       round(100e0 * count_if(pr_state IS NULL) / count(*), 3) AS pr_state,
       round(100e0 * count_if(merged IS NULL) / count(*), 3) AS merged,
       round(100e0 * count_if(draft IS NULL) / count(*), 3) AS draft,
       round(100e0 * count_if(pr_created_at IS NULL) / count(*), 3) AS pr_created_at,
       round(100e0 * count_if(pr_closed_at IS NULL) / count(*), 3) AS pr_closed_at,
       round(100e0 * count_if(merged_at IS NULL) / count(*), 3) AS merged_at,
       round(100e0 * count_if(additions IS NULL) / count(*), 3) AS additions,
       round(100e0 * count_if(deletions IS NULL) / count(*), 3) AS deletions,
       round(100e0 * count_if(changed_files IS NULL) / count(*), 3) AS changed_files,
       round(100e0 * count_if(commits IS NULL) / count(*), 3) AS commits,
       round(100e0 * count_if(base_repo_id IS NULL) / count(*), 3) AS base_repo_id
FROM lake.silver.pull_request_events;

SELECT 'issues_events' AS t, count(*) AS rows_,
       round(100e0 * count_if(action IS NULL) / count(*), 3) AS action,
       round(100e0 * count_if(issue_id IS NULL) / count(*), 3) AS issue_id,
       round(100e0 * count_if(issue_number IS NULL) / count(*), 3) AS issue_number,
       round(100e0 * count_if(issue_state IS NULL) / count(*), 3) AS issue_state,
       round(100e0 * count_if(issue_created_at IS NULL) / count(*), 3) AS issue_created_at,
       round(100e0 * count_if(issue_closed_at IS NULL) / count(*), 3) AS issue_closed_at,
       round(100e0 * count_if(comments IS NULL) / count(*), 3) AS comments,
       round(100e0 * count_if(labels IS NULL) / count(*), 3) AS labels_null,
       round(100e0 * count_if(cardinality(labels) > 0) / count(*), 2) AS pct_with_labels
FROM lake.silver.issues_events;

SELECT 'issue_comment_events' AS t, count(*) AS rows_,
       round(100e0 * count_if(action IS NULL) / count(*), 3) AS action,
       round(100e0 * count_if(issue_id IS NULL) / count(*), 3) AS issue_id,
       round(100e0 * count_if(issue_number IS NULL) / count(*), 3) AS issue_number,
       round(100e0 * count_if(comment_id IS NULL) / count(*), 3) AS comment_id,
       round(100e0 * count_if(is_pr_comment) / count(*), 2) AS pct_on_pr
FROM lake.silver.issue_comment_events;

SELECT 'fork_events' AS t, count(*) AS rows_,
       round(100e0 * count_if(forkee_id IS NULL) / count(*), 3) AS forkee_id,
       round(100e0 * count_if(forkee_full_name IS NULL) / count(*), 3) AS forkee_full_name
FROM lake.silver.fork_events;

-- 4) Value domain of `action` per typed table
SELECT t, action, n, round(100e0 * n / sum(n) OVER (PARTITION BY t), 2) AS pct FROM (
  SELECT 'pull_request' AS t, action, count(*) AS n FROM lake.silver.pull_request_events GROUP BY 2
  UNION ALL SELECT 'issues', action, count(*) FROM lake.silver.issues_events GROUP BY 2
  UNION ALL SELECT 'issue_comment', action, count(*) FROM lake.silver.issue_comment_events GROUP BY 2
  UNION ALL SELECT 'watch', action, count(*) FROM lake.silver.watch_events GROUP BY 2)
ORDER BY t, n DESC;

-- 5) Conditional fields are consistent with the action (null only where GitHub leaves them empty)
SELECT count_if(action = 'closed')                                      AS pr_closed,
       count_if(action = 'closed' AND pr_closed_at IS NULL)             AS closed_without_closed_at,
       count_if(action = 'closed' AND merged)                           AS pr_merged,
       count_if(merged AND merged_at IS NULL)                           AS merged_without_merged_at,
       count_if(NOT merged AND merged_at IS NOT NULL)                   AS merged_at_but_not_merged,
       count_if(action = 'opened' AND pr_state <> 'open')               AS opened_not_open
FROM lake.silver.pull_request_events;

-- 6) Top-level payload keys of the 9 event types without a typed table (one day, 2025-03-12)
SELECT event_type, keys, count(*) AS events FROM (
  SELECT event_type,
         array_join(array_sort(map_keys(CAST(json_parse(payload) AS map(varchar, json)))), ', ') AS keys
  FROM lake.bronze.gh_events
  WHERE source_date = DATE '2025-03-12'
    AND event_type NOT IN ('PushEvent', 'PullRequestEvent', 'IssuesEvent', 'IssueCommentEvent',
                           'ForkEvent', 'WatchEvent'))
GROUP BY 1, 2 ORDER BY 1, 3 DESC;

-- 7) Value domains of the main field of those types (one day, 2025-03-12)
SELECT event_type,
       coalesce(json_extract_scalar(payload, '$.review.state'), json_extract_scalar(payload, '$.ref_type'),
                json_extract_scalar(payload, '$.action')) AS value, count(*) AS events
FROM lake.bronze.gh_events WHERE source_date = DATE '2025-03-12'
  AND event_type IN ('PullRequestReviewEvent', 'CreateEvent', 'DeleteEvent', 'ReleaseEvent', 'MemberEvent')
GROUP BY 1, 2 ORDER BY 1, 3 DESC;
