#!/usr/bin/env bash
# E3: time 4 queries x 3 partition layouts x 3 runs on Trino, plus EXPLAIN ANALYZE once per pair
# (bytes/rows actually read) and file statistics per layout.
#   bash experiments/run_e3.sh              # tables must exist: jobs/experiments/e3_layouts.py
# Output: experiments/results/e3.csv (one row per run, latency measured by Trino itself),
#         experiments/results/e3_files.txt, experiments/results/e3_explain/<query>_<layout>.txt,
#         experiments/results/e3_scan.csv (physical bytes and splits read per query and layout)
set -euo pipefail
RUNS=${RUNS:-3}
REPO_ID=${REPO_ID:-41881900}   # microsoft/vscode
res=experiments/results; mkdir -p "$res/e3_explain"
trino() { kubectl -n serving exec -i deploy/trino-coordinator -- trino --output-format="${FMT:-CSV_UNQUOTED}" 2>&1 \
          | grep -v -e 'org.jline.utils.Log' -e 'Unable to create a system terminal'; }
layouts="e3_l1_days e3_l2_month_bucket e3_l3_days_type"

q() {  # $1 query name, $2 table -> SQL text
  case $1 in
    one_day)  echo "SELECT count(*), count(DISTINCT actor_id) FROM $2 WHERE created_at >= TIMESTAMP '2025-03-05 00:00:00 UTC' AND created_at < TIMESTAMP '2025-03-06 00:00:00 UTC'";;
    one_repo) echo "SELECT event_type, count(*) FROM $2 WHERE repo_id = $REPO_ID GROUP BY 1";;
    one_type) echo "SELECT count(DISTINCT repo_id) FROM $2 WHERE event_type = 'ForkEvent'";;
    full_agg) echo "SELECT event_type, count(*) FROM $2 GROUP BY 1";;
  esac
}
queries="one_day one_repo one_type full_agg"

# File statistics per layout (small-file / imbalance evidence).
for l in $layouts; do
  echo "SELECT '$l' AS layout, count(*) AS files, count(DISTINCT partition) AS partitions,
         round(sum(file_size_in_bytes)/1e9, 3) AS gb, round(avg(file_size_in_bytes)/1e6, 2) AS avg_mb,
         round(min(file_size_in_bytes)/1e3, 1) AS min_kb, round(max(file_size_in_bytes)/1e6, 1) AS max_mb,
         round(approx_percentile(file_size_in_bytes, 0.5)/1e6, 2) AS median_mb
         FROM lake.exp.\"$l\$files\";"
done | FMT=ALIGNED trino > "$res/e3_files.txt"
cat "$res/e3_files.txt"

# Timed runs; each statement carries a tag so its latency can be read from system.runtime.queries.
tag=e3_$(date +%Y%m%d%H%M%S)
for r in $(seq 1 "$RUNS"); do
  for qq in $queries; do
    for l in $layouts; do
      sql=$(q "$qq" "lake.exp.$l")
      # add the tag as an extra constant column before FROM (GROUP BY ordinals stay valid)
      tagged=$(echo "$sql" | sed "s/ FROM /, '$tag|$r|$qq|$l' AS tag FROM /")
      echo "$tagged;" | trino > /dev/null
      echo "run=$r $qq $l done"
    done
  done
done

# EXPLAIN ANALYZE once per (query, layout): physical input bytes / rows of the table scan.
for qq in $queries; do
  for l in $layouts; do
    echo "EXPLAIN ANALYZE $(q "$qq" "lake.exp.$l");" | FMT=ALIGNED trino > "$res/e3_explain/${qq}_$l.txt"
  done
done
# Table-scan line of each plan -> CSV: rows/bytes after decoding, physical bytes read, splits (= files read).
# "Filtered: x%" (rows dropped by the filter after reading) is present only when the scan has a filter.
echo "query,layout,input_rows,input_size,filtered,physical_input,splits" > "$res/e3_scan.csv"
for qq in $queries; do
  for l in $layouts; do
    sed -n 's/.*Input: \([0-9]*\) rows (\([^)]*\)), \(Filtered: \([^,]*\), \)\{0,1\}Physical input: \([^,]*\), .*Splits: \([0-9]*\).*/\1,\2,\4,\5,\6/p' \
      "$res/e3_explain/${qq}_$l.txt" | head -1 | sed "s/^/$qq,$l,/" >> "$res/e3_scan.csv"
  done
done
cat "$res/e3_scan.csv"

# Latencies as measured by Trino (end - created), one CSV row per run.
echo "SELECT split_part(t, '|', 2) AS run, split_part(t, '|', 3) AS query, split_part(t, '|', 4) AS layout,
             date_diff('millisecond', created, \"end\") / 1e3 AS seconds, state
      FROM (SELECT regexp_extract(query, '''($tag\|[^'']*)''', 1) AS t, created, \"end\", state
            FROM system.runtime.queries WHERE query LIKE '%$tag|%' AND query NOT LIKE '%system.runtime%')
      ORDER BY 1, 2, 3;" | FMT=CSV_HEADER_UNQUOTED trino > "$res/e3.csv"
cat "$res/e3.csv"
