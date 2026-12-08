-- A9. Community metric: 72-hour issue response rate (IRR72), built by jobs/gold/build.py.
-- For each issue opened by a human on 2025-03-03..20 (so 72 h are fully observed), did another
-- human comment on it or close it within 72 h?  Per repo with >= 10 such issues:
--   IRR72 = responded_72h / issues_opened
-- Only "eligible" repos count (>= 5 distinct openers, none with > 50% of the issues): this drops
-- automated issue feeds (uptime monitors, crash reporters) opened by one non-[bot] account.
-- Output: distribution of IRR72 over eligible repos, of their median response time, the overall
-- rate, and how many repos the eligibility rule removed.
WITH r AS (SELECT * FROM lake.gold.community_metric WHERE eligible)
SELECT 'IRR72 over eligible repos' AS what, count(*) AS n,
       round(approx_percentile(response_rate_72h, 0.1), 3) AS p10,
       round(approx_percentile(response_rate_72h, 0.25), 3) AS p25,
       round(approx_percentile(response_rate_72h, 0.5), 3) AS p50,
       round(approx_percentile(response_rate_72h, 0.75), 3) AS p75,
       round(approx_percentile(response_rate_72h, 0.9), 3) AS p90,
       round(100e0 * count_if(response_rate_72h = 0) / count(*), 1) AS pct_zero
FROM r
UNION ALL
SELECT 'median response hours (eligible repos)', count(*),
       round(approx_percentile(median_hours_responded, 0.1), 2),
       round(approx_percentile(median_hours_responded, 0.25), 2),
       round(approx_percentile(median_hours_responded, 0.5), 2),
       round(approx_percentile(median_hours_responded, 0.75), 2),
       round(approx_percentile(median_hours_responded, 0.9), 2), NULL
FROM r WHERE median_hours_responded IS NOT NULL
UNION ALL
SELECT 'IRR72 pooled over issues of eligible repos', sum(issues_opened), NULL, NULL,
       round(1e0 * sum(responded_72h) / sum(issues_opened), 3), NULL, NULL, NULL
FROM r
UNION ALL
SELECT 'repos >= 10 issues removed as not eligible', count(*), NULL, NULL,
       round(1e0 * sum(responded_72h) / sum(issues_opened), 3), NULL, NULL, NULL
FROM lake.gold.community_metric WHERE NOT eligible;
