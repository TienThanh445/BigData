#!/usr/bin/env bash
# E7 (stretch goal "storage compaction"): the E3 week written by 168 hourly appends, then Iceberg
# maintenance step by step. After each step the table is measured on Trino exactly like E3
# (same 4 queries, RUNS runs each, EXPLAIN ANALYZE once per query) plus file/snapshot/manifest
# counts and the bytes the table really occupies in MinIO.
#   bash experiments/run_e7.sh          # about 20 minutes; needs image gh-spark:0.9
# Steps (jobs/experiments/e7_compaction.py --mode ...):
#   appended  build   : 168 hourly appends, one file each
#   binpack   binpack : rewrite_data_files, bin-packing to 256 MB files per day
#   sorted    sort    : rewrite_data_files, sort by repo_id
#   expired   expire  : expire_snapshots, keep only the current snapshot
# Output: experiments/results/e7.csv (one row per timed query), e7_state.txt (files/snapshots per
#         step), e7_storage.csv (bytes in MinIO per step), e7_scan.csv (bytes/splits read),
#         e7_explain/<query>_<step>.txt, e7_<mode>_driver.txt (Spark result lines).
set -euo pipefail
TAG=${TAG:-0.9}   # set before lib.sh, which defaults TAG to 0.7
source experiments/lib.sh
export TAG
RUNS=${RUNS:-3}
REPO_ID=${REPO_ID:-41881900}   # microsoft/vscode, as in E3
T=lake.exp.e7_events
mkdir -p "$res/e7_explain"

trino() { kubectl -n serving exec -i deploy/trino-coordinator -- trino --output-format="${FMT:-CSV_UNQUOTED}" 2>&1 \
          | grep -v -e 'org.jline.utils.Log' -e 'Unable to create a system terminal'; }
start_trino() {
  kubectl -n serving scale deploy/trino-coordinator --replicas=1
  kubectl -n serving rollout status deploy/trino-coordinator --timeout=300s
  until echo "SELECT 1;" | trino 2>/dev/null | grep -qx 1; do sleep 5; done
}
q() {  # same queries as run_e3.sh
  case $1 in
    one_day)  echo "SELECT count(*), count(DISTINCT actor_id) FROM $T WHERE created_at >= TIMESTAMP '2025-03-05 00:00:00 UTC' AND created_at < TIMESTAMP '2025-03-06 00:00:00 UTC'";;
    one_repo) echo "SELECT event_type, count(*) FROM $T WHERE repo_id = $REPO_ID GROUP BY 1";;
    one_type) echo "SELECT count(DISTINCT repo_id) FROM $T WHERE event_type = 'ForkEvent'";;
    full_agg) echo "SELECT event_type, count(*) FROM $T GROUP BY 1";;
  esac
}
queries="one_day one_repo one_type full_agg"

spark_step() {  # $1 mode: run the Spark step with Trino stopped (memory), keep its result lines
  stop_trino
  bash scripts/submit.sh "e7-$1" 4 jobs/experiments/e7_compaction.py --mode "$1" > "$res/e7_$1_driver.txt" \
    || { cat "$res/e7_$1_driver.txt"; echo "e7-$1 failed" >&2; exit 1; }
  cat "$res/e7_$1_driver.txt"
}

measure() {  # $1 step name
  local step=$1
  start_trino
  # files, snapshots, manifests of the current table state (Iceberg metadata tables)
  echo "SELECT '$step' AS step, count(*) AS files, count(DISTINCT partition) AS partitions,
         sum(record_count) AS rows, round(sum(file_size_in_bytes)/1e6, 1) AS mb,
         round(avg(file_size_in_bytes)/1e6, 2) AS avg_mb, round(min(file_size_in_bytes)/1e3, 1) AS min_kb,
         round(max(file_size_in_bytes)/1e6, 1) AS max_mb,
         (SELECT count(*) FROM lake.exp.\"e7_events\$snapshots\") AS snapshots,
         (SELECT count(*) FROM lake.exp.\"e7_events\$manifests\") AS manifests
         FROM lake.exp.\"e7_events\$files\";" | FMT=ALIGNED trino >> "$res/e7_state.txt"
  # everything the table keeps in MinIO (data + metadata, including files of old snapshots)
  local path
  path=$(echo "SELECT file_path FROM lake.exp.\"e7_events\$files\" LIMIT 1;" | trino | sed -n 's#^s3a\?://\(.*\)/data/.*#\1#p')
  kubectl -n storage exec deploy/minio -- mc du --json "local/$path" \
    | python3 -c "import json,sys; d=json.load(sys.stdin); print('$step,%d,%d' % (d['size'], d['objects']))" \
    >> "$res/e7_storage.csv"
  # timed runs; the tag lets us read Trino's own latency from system.runtime.queries
  local tag=e7_${step}_$(date +%Y%m%d%H%M%S)
  for r in $(seq 1 "$RUNS"); do
    for qq in $queries; do
      echo "$(q "$qq" | sed "s/ FROM /, '$tag|$r|$qq|$step' AS tag FROM /");" | trino > /dev/null
      echo "$step run=$r $qq done"
    done
  done
  for qq in $queries; do
    echo "EXPLAIN ANALYZE $(q "$qq");" | FMT=ALIGNED trino > "$res/e7_explain/${qq}_$step.txt"
    sed -n 's/.*Input: \([0-9]*\) rows (\([^)]*\)), \(Filtered: \([^,]*\), \)\{0,1\}Physical input: \([^,]*\), .*Splits: \([0-9]*\).*/\1,\2,\4,\5,\6/p' \
      "$res/e7_explain/${qq}_$step.txt" | head -1 | sed "s/^/$qq,$step,/" >> "$res/e7_scan.csv"
  done
  echo "SELECT split_part(t, '|', 2) AS run, split_part(t, '|', 3) AS query, split_part(t, '|', 4) AS step,
               date_diff('millisecond', created, \"end\") / 1e3 AS seconds, state
        FROM (SELECT regexp_extract(query, '''($tag\|[^'']*)''', 1) AS t, created, \"end\", state
              FROM system.runtime.queries WHERE query LIKE '%$tag|%' AND query NOT LIKE '%system.runtime%')
        ORDER BY 1, 2;" | trino >> "$res/e7.csv"
}

: > "$res/e7_state.txt"
echo "step,bytes,objects" > "$res/e7_storage.csv"
echo "query,step,input_rows,input_size,filtered,physical_input,splits" > "$res/e7_scan.csv"
echo "run,query,step,seconds,state" > "$res/e7.csv"

spark_step build;   measure appended
spark_step binpack; measure binpack
spark_step sort;    measure sorted
spark_step expire;  measure expired

cat "$res/e7_state.txt" "$res/e7_storage.csv" "$res/e7_scan.csv"
python3 - "$res/e7.csv" <<'PY'
import csv, statistics, sys
rows = list(csv.DictReader(open(sys.argv[1])))
for step in dict.fromkeys(r["step"] for r in rows):
    print(step, {q: statistics.median(float(r["seconds"]) for r in rows if r["step"] == step and r["query"] == q)
                 for q in dict.fromkeys(r["query"] for r in rows)})
PY
