# Shared by experiments/run_e2.sh, run_e4.sh, run_e5.sh, run_e6.sh (sourced, not run).
# Experiment standard (experiments/README.md): executors of 1 core + 2g heap + 1g overhead, driver 1500m,
# Trino scaled to 0 while Spark is measured. Query: jobs/experiments/scale_query.py (image tag TAG).
res=experiments/results; mkdir -p "$res"
TAG=${TAG:-0.7}
export EXEC_MEM=${EXEC_MEM:-2g} DRIVER_MEM=${DRIVER_MEM:-1500m}
export EXTRA_CONF=${EXTRA_CONF:-"spark.executor.memoryOverhead: 1g"}
EQ_HEADER=config,executors,run,variant,rows_in,seconds,rows_out,checksum

stop_trino() {   # Spark + Trino (12G heap) together exceed the WSL memory
  kubectl -n serving scale deploy/trino-coordinator --replicas=0
  kubectl -n serving wait --for=delete pod -l app.kubernetes.io/name=trino --timeout=180s || true
}

# eq_csv <config> <executors> <driver-log>: the "EQ run=..." lines of scale_query.py as CSV rows
eq_csv() {
  sed -n "s/^EQ run=\([0-9]*\) variant=\([^ ]*\) rows_in=\([0-9]*\) seconds=\([0-9.]*\) rows_out=\([0-9]*\) checksum=\([-0-9]*\).*/$1,$2,\1,\2,\3,\4,\5,\6/p" "$3"
}

# evlog <app-name> <prefix>: event log -> $res/<prefix>_execs.txt (per SQL execution)
#                                       + $res/<prefix>_stages.txt (per stage attempt, executor events)
evlog() {
  bash scripts/get_eventlog.sh "$1" "/tmp/$1.evlog.json"
  python3 experiments/eventlog_summary.py "/tmp/$1.evlog.json" > "$res/$2_execs.txt"
  python3 experiments/eventlog_summary.py "/tmp/$1.evlog.json" --stages > "$res/$2_stages.txt"
}
