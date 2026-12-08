#!/usr/bin/env bash
# E5: kill one executor pod while the query runs, then check how Spark recovers and that the result is
# unchanged. Same query/data/cluster as the 4-executor point of E4 (run E4 first: it is the baseline).
#   bash experiments/run_e5.sh             # KILL_AFTER (seconds) default = half the E4 4-executor median
#   OUT=e5_fastdetect E5_CONF=$'spark.kubernetes.executor.apiPollingInterval: 5s\nspark.kubernetes.executor.missingPodDetectDelta: 5s' \
#     bash experiments/run_e5.sh           # variant: the driver checks the executor pods every 5 s instead of 30 s
# In each of the 3 runs: wait for "EQ start run=<r>" in the driver log, sleep KILL_AFTER, force-delete one
# running executor pod (like a node/pod crash), then wait until Kubernetes runs a replacement executor.
# Output (prefix OUT, default e5): experiments/results/<OUT>.csv (runs), <OUT>_kills.csv (pod killed,
#         replacement, recovery time), <OUT>_driver.log, <OUT>_execs.txt, <OUT>_stages.txt (stage attempts > 0, failed tasks, executor events)
set -euo pipefail
source experiments/lib.sh
out=${OUT:-e5}
name=$(echo "$out" | tr '_' '-')-fault
if [ -n "${E5_CONF:-}" ]; then EXTRA_CONF=$(printf '%s\n%s' "$EXTRA_CONF" "$E5_CONF"); export EXTRA_CONF; fi
if [ -z "${KILL_AFTER:-}" ]; then
  KILL_AFTER=$(awk -F, '$1=="week" && $2==4 {print $6}' "$res/e4.csv" | sort -g | sed -n 2p | awk '{print int($1/2)}')
fi
echo "KILL_AFTER=${KILL_AFTER}s"
stop_trino
kubectl -n processing delete sparkapplication "$name" --ignore-not-found --wait=true
TAG=$TAG bash scripts/submit.sh "$name" 4 jobs/experiments/scale_query.py \
  --start 2025-03-03 --end 2025-03-09 --runs 3 > "$res/${out}_driver.log" 2>&1 &
sub=$!

execs() {  # running executor pods of this application
  kubectl -n processing get pods -l "spark-role=executor,spark-app-selector=$app" \
    --field-selector=status.phase=Running -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}'
}
echo "run,killed_pod,killed_at_utc,replacement_pod,replacement_running_after_s" > "$res/${out}_kills.csv"
for r in 1 2 3; do
  # wait for the timed run r to start (polling the driver log; grep -c reads it to the end)
  until [ "$(kubectl -n processing logs "$name-driver" 2>/dev/null | grep -c "^EQ start run=$r" || true)" -ge 1 ]; do
    kill -0 $sub 2>/dev/null || { echo "job ended before run $r"; cat "$res/${out}_driver.log"; exit 1; }
    sleep 2
  done
  app=$(kubectl -n processing get sparkapplication "$name" -o jsonpath='{.status.sparkApplicationId}')
  sleep "$KILL_AFTER"
  before=$(execs)
  victim=$(echo "$before" | head -1)
  t0=$(date +%s.%N); at=$(date -u +%FT%TZ)
  kubectl -n processing delete pod "$victim" --grace-period=0 --force
  echo "run $r: killed $victim at $at"
  new=""; waited=0
  while [ -z "$new" ] && [ $waited -lt 300 ]; do
    sleep 1; waited=$((waited + 1))
    new=$(execs | grep -vxF -f <(echo "$before") || true)
  done
  rec=$(awk -v a="$t0" -v b="$(date +%s.%N)" 'BEGIN {printf "%.1f", b - a}')
  echo "run $r: replacement ${new:-none} running after ${rec}s"
  echo "$r,$victim,$at,${new:-none},$rec" >> "$res/${out}_kills.csv"
done
wait $sub || echo "submit.sh exited nonzero (see ${out}_driver.log)"
cat "$res/${out}_driver.log"
echo "$EQ_HEADER" > "$res/${out}.csv"
eq_csv fault 4 "$res/${out}_driver.log" >> "$res/${out}.csv"
evlog "$name" "$out"
cat "$res/${out}_kills.csv" "$res/${out}.csv"
echo "baseline checksum (E4, 4 executors):"; awk -F, '$1=="week" && $2==4 {print $8}' "$res/e4.csv" | sort -u
echo "fault checksum:";                       awk -F, 'NR>1 {print $8}' "$res/${out}.csv" | sort -u
grep -E "^EQSNAP|executor_removed|executor_added|attempt=[1-9]" "$res/${out}_driver.log" "$res/${out}_stages.txt" || true
