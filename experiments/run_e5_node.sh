#!/usr/bin/env bash
# E5b: a whole node crashes while the query runs (E5 only kills one executor pod).
# The k3d node is a Docker container: `docker kill` stops it at once, like a machine losing power.
# Same query, data and executor size as E4/E5 (4 executors, jobs/experiments/scale_query.py, week 03-03..09).
#   bash experiments/run_e5_node.sh            # NODE=k3d-gh-agent-1, DRIVER_NODE=k3d-gh-agent-0, KILL_AFTER=4
#   OUT=e5_node_shot RUNS=1 bash experiments/run_e5_node.sh   # one run into separate files (screenshots)
# Safety: the victim node must hold no PersistentVolume (MinIO, Postgres) and no driver. The script refuses
# a node with a PV, drains the victim once (CoreDNS, History Server... move to other nodes) and pins the
# driver to DRIVER_NODE (spark.kubernetes.driver.node.selector.*), so only executors run on the victim.
# Each of the 3 runs is its own application with --runs 2: run 1 = warm-up without fault (reference),
# run 2 = the node is killed KILL_AFTER s after "EQ start run=2". After the application ends the node is
# started again and the script waits until it is Ready.
# Output: experiments/results/e5_node.csv (EQ lines), e5_node_kills.csv (per run: executors on the node,
#         node NotReady after, replacement executor Running after), e5_node_timeline.txt (what Spark saw,
#         experiments/e5_node_timeline.py), e5_node_r<r>_driver.log, _execs.txt, _stages.txt
set -euo pipefail
source experiments/lib.sh
NODE=${NODE:-k3d-gh-agent-1}
DRIVER_NODE=${DRIVER_NODE:-k3d-gh-agent-0}
KILL_AFTER=${KILL_AFTER:-4}
out=${OUT:-e5_node}

if kubectl get pv -o jsonpath='{range .items[*]}{.spec.nodeAffinity.required.nodeSelectorTerms[0].matchExpressions[0].values[0]}{"\n"}{end}' | grep -qx "$NODE"; then
  echo "ABORT: $NODE holds a PersistentVolume" >&2; exit 1
fi
stop_trino
kubectl drain "$NODE" --ignore-daemonsets --delete-emptydir-data --timeout=300s
kubectl uncordon "$NODE"
kubectl -n kube-system rollout status deploy/coredns --timeout=180s
EXTRA_CONF=$(printf '%s\n%s' "$EXTRA_CONF" "spark.kubernetes.driver.node.selector.kubernetes.io/hostname: $DRIVER_NODE")
export EXTRA_CONF

node_ready() { kubectl get node "$NODE" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}'; }
execs() {  # "<pod> <node>" of the running executors of application $app
  kubectl -n processing get pods -l "spark-role=executor,spark-app-selector=$app" \
    --field-selector=status.phase=Running -o jsonpath='{range .items[*]}{.metadata.name} {.spec.nodeName}{"\n"}{end}'
}

echo "$EQ_HEADER" > "$res/$out.csv"
echo "run,node,executors_on_node,killed_at_utc,node_notready_after_s,replacement_running_after_s,app_state" > "$res/${out}_kills.csv"
for r in $(seq 1 "${RUNS:-3}"); do
  name=$(echo "$out" | tr _ -)-r$r; log="$res/${out}_r${r}_driver.log"
  kubectl -n processing delete sparkapplication "$name" --ignore-not-found --wait=true
  TAG=$TAG bash scripts/submit.sh "$name" 4 jobs/experiments/scale_query.py \
    --start 2025-03-03 --end 2025-03-09 --runs 2 > "$log" 2>&1 &
  sub=$!
  until [ "$(kubectl -n processing logs "$name-driver" 2>/dev/null | grep -c "^EQ start run=2" || true)" -ge 1 ]; do
    kill -0 $sub 2>/dev/null || { echo "job ended before run 2"; cat "$log"; exit 1; }
    sleep 1
  done
  app=$(kubectl -n processing get sparkapplication "$name" -o jsonpath='{.status.sparkApplicationId}')
  sleep "$KILL_AFTER"
  before=$(execs); echo "$before"
  on_node=$(echo "$before" | awk -v n="$NODE" '$2==n' | wc -l)
  t0=$(date +%s.%N); at=$(date -u +%FT%TZ)
  docker kill "$NODE" >/dev/null
  echo "run $r: killed node $NODE at $at ($on_node executors on it)"
  notready=""; repl=""
  while kill -0 $sub 2>/dev/null; do
    now=$(awk -v a="$t0" -v b="$(date +%s.%N)" 'BEGIN {printf "%.1f", b - a}')
    [ -z "$notready" ] && [ "$(node_ready)" != "True" ] && notready=$now && echo "  node not Ready after ${now}s"
    if [ -z "$repl" ] && execs | awk '{print $1}' | grep -vxF -f <(echo "$before" | awk '{print $1}') | grep -q .; then
      repl=$now; echo "  replacement executor Running after ${now}s"
    fi
    sleep 1
  done
  wait $sub && st=COMPLETED || st=FAILED
  echo "$r,$NODE,$on_node,$at,${notready:-none},${repl:-none},$st" >> "$res/${out}_kills.csv"
  eq_csv node_fault 4 "$log" >> "$res/$out.csv"
  evlog "$name" "${out}_r$r"
  docker start "$NODE" >/dev/null
  kubectl wait --for=condition=Ready "node/$NODE" --timeout=300s
  echo "run $r: $NODE Ready again"
done
for r in $(seq 1 "${RUNS:-3}"); do
  python3 experiments/e5_node_timeline.py "/tmp/$(echo "$out" | tr _ -)-r$r.evlog.json" "$res/${out}_kills.csv" $r
done > "$res/${out}_timeline.txt"
cat "$res/${out}_kills.csv" "$res/$out.csv"
echo "baseline checksum (E4, 4 executors):"; awk -F, '$1=="week" && $2==4 {print $8}' "$res/e4.csv" | sort -u
echo "node-fault checksum:";                  awk -F, 'NR>1 {print $8}' "$res/$out.csv" | sort -u
