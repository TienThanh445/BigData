#!/usr/bin/env bash
# E1: raw JSON vs Parquet vs Iceberg (Spark, 4 executors x 1 core / 2g, Trino scaled to 0).
#   bash experiments/run_e1.sh            # prepare Parquet copies, then 5 queries x 4 formats x 3 runs
#   SKIP_PREPARE=1 bash experiments/run_e1.sh
# Code: jobs/experiments/e1_formats.py. Output: experiments/results/e1.csv, e1_sizes.csv, e1_driver.log
set -euo pipefail
res=experiments/results; mkdir -p "$res"
TAG=${TAG:-0.6}; EXECS=${EXECS:-4}
# Experiment standard (experiments/README.md): 1 core + 2g heap + 1g overhead per executor, driver 1500m.
# The default 384m overhead got executors OOM-killed while writing Parquet (off-heap compression buffers).
export EXEC_MEM=${EXEC_MEM:-2g} DRIVER_MEM=${DRIVER_MEM:-1500m}
export EXTRA_CONF=${EXTRA_CONF:-"spark.executor.memoryOverhead: 1g"}
kubectl -n serving scale deploy/trino-coordinator --replicas=0
# wait until the Trino pod (12G heap) is really gone: Spark + Trino together exceed the WSL memory
kubectl -n serving wait --for=delete pod -l app.kubernetes.io/name=trino --timeout=180s || true
if [ "${SKIP_PREPARE:-0}" != 1 ]; then
  TAG=$TAG bash scripts/submit.sh e1-prepare "$EXECS" jobs/experiments/e1_formats.py --prepare
fi
TAG=$TAG bash scripts/submit.sh e1-formats "$EXECS" jobs/experiments/e1_formats.py --runs 3 | tee "$res/e1_driver.log"
echo "format,bytes,files" > "$res/e1_sizes.csv"
sed -n 's/^E1SIZE format=\([^ ]*\) bytes=\([0-9]*\) files=\([0-9]*\).*/\1,\2,\3/p' "$res/e1_driver.log" >> "$res/e1_sizes.csv"
echo "run,query,format,seconds,result" > "$res/e1.csv"
sed -n 's/^E1 run=\([0-9]*\) query=\([^ ]*\) format=\([^ ]*\) seconds=\([0-9.]*\) result=\(.*\)$/\1,\2,\3,\4,"\5"/p' \
  "$res/e1_driver.log" >> "$res/e1.csv"
cat "$res/e1_sizes.csv"; wc -l "$res/e1.csv"
