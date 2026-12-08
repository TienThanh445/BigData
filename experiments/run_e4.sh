#!/usr/bin/env bash
# E4: scale-out 1 -> 2 -> 4 executors, same query (jobs/experiments/scale_query.py) on the same data
# (week 2025-03-03..09 of lake.silver.events), 3 runs per configuration in one Spark application each.
#   bash experiments/run_e4.sh                 # EXECS_LIST="1 2 4" by default
# Output: experiments/results/e4.csv, e4_exec<N>_driver.log, e4_exec<N>_execs.txt, e4_exec<N>_stages.txt
set -euo pipefail
source experiments/lib.sh
stop_trino
echo "$EQ_HEADER" > "$res/e4.csv"
for n in ${EXECS_LIST:-1 2 4}; do
  TAG=$TAG bash scripts/submit.sh "e4-exec$n" "$n" jobs/experiments/scale_query.py \
    --start 2025-03-03 --end 2025-03-09 --runs 3 | tee "$res/e4_exec${n}_driver.log"
  eq_csv week "$n" "$res/e4_exec${n}_driver.log" >> "$res/e4.csv"
  evlog "e4-exec$n" "e4_exec$n"
done
cat "$res/e4.csv"
