#!/usr/bin/env bash
# Backfill bronze -> silver.events -> silver typed tables for a date range (one Spark app per stage).
#   bash scripts/backfill.sh 2025-03-03 2025-03-23 [executors=4]
# Every stage writes per day with overwritePartitions, so a failed run can simply be restarted
# (or restarted from the failed day). Trino is scaled to 0 to free memory for Spark.
set -euo pipefail
start=$1; end=$2; execs=${3:-4}
tag=$(echo "$start" | tr -d '-' | cut -c5-)-$(echo "$end" | tr -d '-' | cut -c5-)
kubectl -n serving scale deploy/trino-coordinator --replicas=0
# wait until the Trino pod (12G heap) is really gone: Spark + Trino together exceed the WSL memory
kubectl -n serving wait --for=delete pod -l app.kubernetes.io/name=trino --timeout=180s || true
echo "== $(date -Is) bronze $start..$end"
bash scripts/submit.sh "bronze-$tag" "$execs" jobs/bronze/load_day.py --start "$start" --end "$end"
echo "== $(date -Is) silver.events"
bash scripts/submit.sh "silver-$tag" "$execs" jobs/silver/events.py --start "$start" --end "$end"
echo "== $(date -Is) silver typed"
bash scripts/submit.sh "typed-$tag" "$execs" jobs/silver/typed.py --start "$start" --end "$end"
echo "== $(date -Is) done"
