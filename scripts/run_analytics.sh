#!/usr/bin/env bash
# Run analysis queries on Trino, save each result and its wall time.
#   bash scripts/run_analytics.sh                      # all jobs/analytics/a*.sql
#   bash scripts/run_analytics.sh jobs/analytics/a07_time_distribution.sql
#   EXPLAIN=1 bash scripts/run_analytics.sh ...        # also save EXPLAIN ANALYZE (scanned rows/bytes)
# Output: jobs/analytics/results/<name>.txt, <name>.explain.txt, timings.csv (appended).
# A single query can also be run directly, e.g. for a demo:
#   kubectl -n serving exec -i deploy/trino-coordinator -- trino --output-format=ALIGNED < jobs/analytics/a01_volume_by_type.sql
set -uo pipefail   # no -e: one failing query must not stop the others
out=jobs/analytics/results
mkdir -p "$out"
[ -f "$out/timings.csv" ] || echo "run_at,query,seconds,status" > "$out/timings.csv"
files=("$@"); [ ${#files[@]} -gt 0 ] || files=(jobs/analytics/a*.sql)
trino() { kubectl -n serving exec -i deploy/trino-coordinator -- trino --output-format=ALIGNED 2>&1 \
          | grep -v -e 'org.jline.utils.Log' -e 'Unable to create a system terminal'; }
for f in "${files[@]}"; do
  name=$(basename "$f" .sql)
  t0=$(date +%s.%N)
  if trino < "$f" > "$out/$name.txt" && ! grep -q '^Query .* failed' "$out/$name.txt"; then st=ok; else st=failed; fi
  s=$(awk -v a="$t0" -v b="$(date +%s.%N)" 'BEGIN { printf "%.1f", b - a }')
  echo "$(date -Is),$name,$s,$st" >> "$out/timings.csv"
  echo "== $name ${s%.*}s $st"
  if [ "${EXPLAIN:-0}" = 1 ]; then
    { echo "EXPLAIN ANALYZE"; grep -v '^--' "$f" | sed 's/;[[:space:]]*$//'; } | trino > "$out/$name.explain.txt" || true
  fi
done

# Rows / bytes read per table scan, from every saved EXPLAIN ANALYZE (evidence of large scans).
for e in "$out"/a*.explain.txt; do
  awk -v q="$(basename "$e" .explain.txt)" '
    /(Scan[A-Za-z]*|TableScan)\[table = lake:/ { match($0, /lake:[a-z_.]+/); t = substr($0, RSTART + 5, RLENGTH - 5); w = 1; next }
    w && /Input: [0-9]+ rows/ { match($0, /Input: [0-9]+ rows \([^)]*\)/); i = substr($0, RSTART + 7, RLENGTH - 7)
                                match($0, /Physical input: [^,]*/); p = substr($0, RSTART + 16, RLENGTH - 16)
                                printf "%-32s %-30s %-28s physical %s\n", q, t, i, p; w = 0 }' "$e"
done > "$out/scan_summary.txt"
