-- A8b. Emerging repositories: no activity in the previous 7 days, then >= 10 human actors a day.
SELECT max_by(repo_name, event_date) AS repo_name, min(event_date) AS first_big_day,
       max(human_actors) AS max_daily_actors, sum(events) AS events_on_big_days
FROM lake.gold.repo_growth_daily
WHERE is_new
GROUP BY repo_id
ORDER BY max_daily_actors DESC
LIMIT 15;
