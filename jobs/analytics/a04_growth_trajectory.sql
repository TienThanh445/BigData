-- A4. Repository growth trajectory: cumulative stars and forks per day for the 10 repos with
-- the most stars over the 21 days (reads gold.repo_daily_activity).
WITH top AS (
  SELECT repo_id FROM lake.gold.repo_daily_activity
  GROUP BY repo_id ORDER BY sum(stars) DESC LIMIT 10)
SELECT a.repo_name, a.event_date, a.stars, a.forks,
       sum(a.stars) OVER (PARTITION BY a.repo_id ORDER BY a.event_date) AS cum_stars,
       sum(a.forks) OVER (PARTITION BY a.repo_id ORDER BY a.event_date) AS cum_forks
FROM lake.gold.repo_daily_activity a JOIN top ON top.repo_id = a.repo_id
ORDER BY a.repo_name, a.event_date;
