-- A2. Distinct contributors (actors) per day and over the whole period, humans vs bots
-- (full scan of silver.events). Exact count(DISTINCT) next to approx_distinct (HyperLogLog,
-- standard error 2.3%). Bot = login ending in "[bot]".
SELECT coalesce(CAST(event_date AS varchar), 'ALL 21 days') AS day,
       count(DISTINCT actor_id) AS actors,
       count(DISTINCT CASE WHEN NOT is_bot THEN actor_id END) AS human_actors,
       count(DISTINCT CASE WHEN is_bot THEN actor_id END) AS bot_actors,
       round(100e0 * count_if(is_bot) / count(*), 1) AS bot_event_pct,
       approx_distinct(actor_id) AS actors_approx
FROM lake.silver.events
GROUP BY GROUPING SETS ((event_date), ())
ORDER BY day;
