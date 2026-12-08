-- Data-quality checks on the loaded data (2025-03-03..23), complementing scripts/check_backfill.sql
-- (per-day bronze = manifest lines, quarantine, bronze vs silver, typed totals). Used by docs/data-quality.md.
--   kubectl -n serving exec -i deploy/trino-coordinator -- trino --output-format=ALIGNED \
--     < scripts/data_quality.sql 2>/dev/null > docs/data/data_quality_2025-03.txt
-- About 6-8 minutes (Trino 1 pod; queries 1, 1b and 9 read the whole payload column).

-- 1) Exact counts of missing envelope values in bronze (the 3 required fields are checked by the
--    bronze job itself: rows without id/type/created_at go to quarantine)
SELECT count(*) AS bronze_rows,
       count_if(actor_id IS NULL OR actor_login IS NULL) AS missing_actor,
       count_if(repo_id IS NULL OR repo_name IS NULL)    AS missing_repo,
       count_if(public IS NULL OR NOT public)            AS not_public,
       count_if(payload IS NULL OR payload = '{}')       AS empty_payload,
       (SELECT count(*) FROM lake.bronze.quarantine)     AS quarantine_rows
FROM lake.bronze.gh_events;

-- 1b) Which event types have an empty payload '{}' (PublicEvent has nothing to say by design)
SELECT event_type, count(*) AS empty_payload FROM lake.bronze.gh_events
WHERE payload = '{}' GROUP BY 1 ORDER BY 2 DESC;

-- 2) created_at vs. the hour of the file that contains the event (file YYYY-MM-DD-H.json.gz)
SELECT hour(created_at) - CAST(regexp_extract(_source_file, '-(\d+)\.json\.gz$', 1) AS integer) AS hour_diff,
       count(*) AS events
FROM lake.bronze.gh_events GROUP BY 1 ORDER BY 1;

-- 3) created_at range of the whole data set (UTC)
SELECT min(created_at) AS first_event, max(created_at) AS last_event FROM lake.silver.events;

-- 4) Duplicate event_id in bronze, one week at a time (keeps the hash table small).
--    For each duplicated id: in how many raw files, and whether the copies are identical.
WITH d AS (SELECT event_id FROM lake.bronze.gh_events
           WHERE source_date BETWEEN DATE '2025-03-03' AND DATE '2025-03-09'
           GROUP BY event_id HAVING count(*) > 1),
c AS (SELECT b.event_id, count(*) AS copies, count(DISTINCT b._source_file) AS files,
             count(DISTINCT b.created_at) AS created_ats,
             count(DISTINCT to_hex(sha256(to_utf8(b.payload)))) AS payloads
      FROM lake.bronze.gh_events b JOIN d ON b.event_id = d.event_id
      WHERE b.source_date BETWEEN DATE '2025-03-03' AND DATE '2025-03-09'
      GROUP BY b.event_id)
SELECT 'week 03-03..09' AS part, count(*) AS dup_ids, sum(copies - 1) AS extra_rows,
       count_if(files > 1) AS in_2_files, count_if(created_ats > 1) AS diff_created_at,
       count_if(payloads > 1) AS diff_payload
FROM c;

WITH d AS (SELECT event_id FROM lake.bronze.gh_events
           WHERE source_date BETWEEN DATE '2025-03-10' AND DATE '2025-03-16'
           GROUP BY event_id HAVING count(*) > 1),
c AS (SELECT b.event_id, count(*) AS copies, count(DISTINCT b._source_file) AS files,
             count(DISTINCT b.created_at) AS created_ats,
             count(DISTINCT to_hex(sha256(to_utf8(b.payload)))) AS payloads
      FROM lake.bronze.gh_events b JOIN d ON b.event_id = d.event_id
      WHERE b.source_date BETWEEN DATE '2025-03-10' AND DATE '2025-03-16'
      GROUP BY b.event_id)
SELECT 'week 03-10..16' AS part, count(*) AS dup_ids, sum(copies - 1) AS extra_rows,
       count_if(files > 1) AS in_2_files, count_if(created_ats > 1) AS diff_created_at,
       count_if(payloads > 1) AS diff_payload
FROM c;

WITH d AS (SELECT event_id FROM lake.bronze.gh_events
           WHERE source_date BETWEEN DATE '2025-03-17' AND DATE '2025-03-23'
           GROUP BY event_id HAVING count(*) > 1),
c AS (SELECT b.event_id, count(*) AS copies, count(DISTINCT b._source_file) AS files,
             count(DISTINCT b.created_at) AS created_ats,
             count(DISTINCT to_hex(sha256(to_utf8(b.payload)))) AS payloads
      FROM lake.bronze.gh_events b JOIN d ON b.event_id = d.event_id
      WHERE b.source_date BETWEEN DATE '2025-03-17' AND DATE '2025-03-23'
      GROUP BY b.event_id)
SELECT 'week 03-17..23' AS part, count(*) AS dup_ids, sum(copies - 1) AS extra_rows,
       count_if(files > 1) AS in_2_files, count_if(created_ats > 1) AS diff_created_at,
       count_if(payloads > 1) AS diff_payload
FROM c;

-- 5) No duplicate event_id left in silver (exact check on 2025-03-05, the day with most duplicates)
SELECT count(*) AS silver_rows_03_05, count(DISTINCT event_id) AS distinct_ids_03_05
FROM lake.silver.events WHERE event_date = DATE '2025-03-05';

-- 6) Bots: share of events and actors flagged by the "[bot]" login suffix
SELECT count(*) AS events, count_if(is_bot) AS bot_events,
       round(100e0 * count_if(is_bot) / count(*), 2) AS pct_bot_events,
       count(DISTINCT actor_id) AS actors, count(DISTINCT CASE WHEN is_bot THEN actor_id END) AS bot_actors
FROM lake.silver.events;

-- 7) The most active accounts WITHOUT the [bot] suffix: automation the rule cannot see
SELECT actor_login, count(*) AS events, round(count(*) / 21e0) AS per_day,
       count(DISTINCT repo_id) AS repos, max_by(event_type, 1) AS sample_type
FROM lake.silver.events WHERE NOT is_bot
GROUP BY actor_login ORDER BY events DESC LIMIT 15;

-- 8) Repositories renamed within the 21 days (same repo_id, more than one repo_name)
SELECT count(*) AS repo_ids, count_if(names > 1) AS renamed, max(names) AS max_names
FROM (SELECT repo_id, count(DISTINCT repo_name) AS names FROM lake.silver.events GROUP BY repo_id);

-- 9) Payload fields removed by GitHub on 2025-10-07 are still present in this range
SELECT event_type, count(*) AS events,
       round(100e0 * count_if(strpos(payload, '"commits":') > 0) / count(*), 2) AS pct_commits,
       round(100e0 * count_if(strpos(payload, '"size":') > 0) / count(*), 2) AS pct_size,
       round(100e0 * count_if(strpos(payload, '"author_association":') > 0) / count(*), 2) AS pct_author_association
FROM lake.bronze.gh_events
WHERE event_type IN ('PushEvent', 'IssuesEvent', 'PullRequestEvent', 'IssueCommentEvent')
GROUP BY event_type ORDER BY events DESC;
