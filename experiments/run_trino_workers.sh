#!/usr/bin/env bash
# Trino: 1 pod (coordinator also runs tasks, infra/trino/values.yaml) vs 1 coordinator + 2 workers on
# different nodes (overlay infra/trino/values-workers.yaml). Same total query memory (8GB) in both.
# Queries: the full-scan analyses A1, A2, A5, A7 on lake.silver.events, 3 runs each, Spark not running.
#   bash experiments/run_trino_workers.sh single     # switch to 1 pod, measure
#   bash experiments/run_trino_workers.sh workers    # switch to 1 + 2 workers, measure
#   bash experiments/run_trino_workers.sh restore    # back to the normal single pod (values.yaml)
# Output: experiments/results/trino_workers.csv (appended), trino_<config>_pods.txt (pod -> node),
#         trino_<config>_<query>.explain.txt (EXPLAIN ANALYZE of the first query: tasks per stage and node)
set -euo pipefail
res=experiments/results; mkdir -p "$res"
cfg=$1
files=(-f infra/trino/values.yaml)
[ "$cfg" = workers ] && files+=(-f infra/trino/values-workers.yaml)
helm upgrade trino trino/trino --version 1.40.0 -n serving "${files[@]}" --wait --timeout 10m
kubectl -n serving scale deploy/trino-coordinator --replicas=1
kubectl -n serving rollout status deploy/trino-coordinator --timeout=600s
[ "$cfg" = workers ] && kubectl -n serving rollout status deploy/trino-worker --timeout=600s
[ "$cfg" = restore ] && exit 0
trino() { kubectl -n serving exec -i deploy/trino-coordinator -- trino --output-format=ALIGNED 2>&1 \
          | grep -v -e 'org.jline.utils.Log' -e 'Unable to create a system terminal'; }
# wait until both workers have joined the coordinator
if [ "$cfg" = workers ]; then
  for i in $(seq 1 60); do
    n=$(echo "SELECT count(*) FROM system.runtime.nodes WHERE state = 'active' AND NOT coordinator"         | trino | grep -Eo '^ *[0-9]+ *$' | tr -d ' ' || true)
    [ "${n:-0}" -ge 2 ] && break; sleep 5
  done
fi
echo "SELECT node_id, http_uri, coordinator, state FROM system.runtime.nodes" | trino | tee "$res/trino_${cfg}_pods.txt"
kubectl -n serving get pods -o wide | tee -a "$res/trino_${cfg}_pods.txt"
[ -f "$res/trino_workers.csv" ] || echo "config,query,run,seconds,status" > "$res/trino_workers.csv"
for q in a01_volume_by_type a02_unique_contributors a05_contributor_concentration a07_time_distribution; do
  f=jobs/analytics/$q.sql
  for r in 1 2 3; do
    t0=$(date +%s.%N)
    if trino < "$f" > /tmp/tw.out && ! grep -q '^Query .* failed' /tmp/tw.out; then st=ok; else st=failed; grep -m1 'failed' /tmp/tw.out || true; fi
    s=$(awk -v a="$t0" -v b="$(date +%s.%N)" 'BEGIN { printf "%.1f", b - a }')
    echo "$cfg,$q,$r,$s,$st" | tee -a "$res/trino_workers.csv"
  done
done
{ echo "EXPLAIN ANALYZE"; grep -v '^--' jobs/analytics/a02_unique_contributors.sql | sed 's/;[[:space:]]*$//'; } \
  | trino > "$res/trino_${cfg}_a02.explain.txt" || true
