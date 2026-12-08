-- A9b. IRR72 for the 20 eligible repos with the most human-opened issues (2025-03-03..20).
SELECT repo_name, issues_opened, distinct_openers, responded_72h, response_rate_72h,
       round(median_hours_responded, 2) AS median_hours_responded
FROM lake.gold.community_metric
WHERE eligible
ORDER BY issues_opened DESC
LIMIT 20;
