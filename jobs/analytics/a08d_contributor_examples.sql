-- A8d. What the contributor surges of A8c are: event types on the peak day of some top repos of A8c (contributors).
SELECT repo_name, event_date, event_type, count(*) AS events, count(DISTINCT actor_id) AS actors
FROM lake.silver.events
WHERE NOT is_bot AND (
  (repo_name = 'Flowseal/zapret-discord-youtube' AND event_date = DATE '2025-03-20') OR
  (repo_name = 'ValveSoftware/csgo-osx-linux' AND event_date = DATE '2025-03-12') OR
  (repo_name = 'home-assistant/operating-system' AND event_date = DATE '2025-03-17') OR
  (repo_name = 'csuet/AdvProg_AY2425' AND event_date = DATE '2025-03-12') OR
  (repo_name = 'woowacourse/java-janggi' AND event_date = DATE '2025-03-20'))
GROUP BY 1, 2, 3 HAVING count(*) >= 5 ORDER BY 1, 4 DESC;
