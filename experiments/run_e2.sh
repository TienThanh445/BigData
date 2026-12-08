#!/usr/bin/env bash
# E2: data scale 10M -> 50M -> 100M+ events, same query (jobs/experiments/scale_query.py) and cluster
# (4 executors), 3 runs per size in one Spark application each.
#   d2  = 2025-03-03..04 (~11.7M events)   d9 = 2025-03-03..11 (~51M)   d21 = 2025-03-03..23 (117.7M)
#   bash experiments/run_e2.sh
# Output: experiments/results/e2.csv, e2_<size>_driver.log, e2_<size>_execs.txt, e2_<size>_stages.txt
set -euo pipefail
source experiments/lib.sh
stop_trino
echo "$EQ_HEADER" > "$res/e2.csv"
for size in ${SIZES:-d2:2025-03-04 d9:2025-03-11 d21:2025-03-23}; do
  cfg=${size%%:*}; end=${size#*:}
  TAG=$TAG bash scripts/submit.sh "e2-$cfg" 4 jobs/experiments/scale_query.py \
    --start 2025-03-03 --end "$end" --runs 3 | tee "$res/e2_${cfg}_driver.log"
  eq_csv "$cfg" 4 "$res/e2_${cfg}_driver.log" >> "$res/e2.csv"
  evlog "e2-$cfg" "e2_$cfg"
done
cat "$res/e2.csv"
