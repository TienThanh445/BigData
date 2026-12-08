-- A7. Activity by UTC hour x day of week (heatmap) as average events per day, so weekdays and
-- weekend days are comparable (full scan of silver.events). 21 days = 3 of each weekday.
SELECT event_hour AS hour_utc,
       count_if(day_of_week(created_at) = 1) / 3 AS mon,
       count_if(day_of_week(created_at) = 2) / 3 AS tue,
       count_if(day_of_week(created_at) = 3) / 3 AS wed,
       count_if(day_of_week(created_at) = 4) / 3 AS thu,
       count_if(day_of_week(created_at) = 5) / 3 AS fri,
       count_if(day_of_week(created_at) = 6) / 3 AS sat,
       count_if(day_of_week(created_at) = 7) / 3 AS sun,
       round((count_if(day_of_week(created_at) >= 6) / 6e0)
             / (count_if(day_of_week(created_at) <= 5) / 15e0), 2) AS weekend_vs_weekday
FROM lake.silver.events
GROUP BY event_hour
ORDER BY event_hour;
