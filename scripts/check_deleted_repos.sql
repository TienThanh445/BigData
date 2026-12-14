-- Activity of two repos from A8/A8b that GitHub later deleted (404 in docs/data/github_check.txt).
-- Run: trino < scripts/check_deleted_repos.sql > docs/data/deleted_repos_activity.txt
SELECT repo_name, event_type, count(*) AS events, count(DISTINCT actor_login) AS actors
FROM lake.silver.events
WHERE repo_name IN ('othmerinqw/Solana_Trading_Mev-Bot', 'vj013il/abyss-trader-pro')
GROUP BY 1, 2 ORDER BY 1, 3 DESC;
