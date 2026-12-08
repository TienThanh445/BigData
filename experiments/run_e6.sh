#!/usr/bin/env bash
# E6: execution plan of the E2/E4 query and where its time goes (stages, shuffle, task skew), then the
# same result with a cheaper plan: variant "prefilter" runs the window only over repos that can reach
# the output. 4 executors, week 2025-03-03..09, 3 runs per variant.
#   bash experiments/run_e6.sh
# Output: experiments/results/e6.csv,
#         e6_<variant>_plan.txt   (explain formatted, before execution)
#         e6_<variant>_final_plan.txt (adaptive plan after the last run, as in the Spark UI SQL tab)
#         e6_<variant>_execs.txt, e6_<variant>_stages.txt (per execution / per stage: task median vs max)
set -euo pipefail
source experiments/lib.sh
stop_trino
echo "$EQ_HEADER" > "$res/e6.csv"
for v in base prefilter; do
  TAG=$TAG bash scripts/submit.sh "e6-$v" 4 jobs/experiments/scale_query.py \
    --start 2025-03-03 --end 2025-03-09 --runs 3 --variant "$v" --explain | tee "$res/e6_${v}_driver.log"
  kubectl -n processing logs "e6-$v-driver" | sed -n '/^EQPLAN-BEGIN/,/^EQPLAN-END/p' > "$res/e6_${v}_plan.txt"
  eq_csv week 4 "$res/e6_${v}_driver.log" >> "$res/e6.csv"
  evlog "e6-$v" "e6_$v"
  # the longest SQL execution is a timed CREATE TABLE AS run: keep its final adaptive plan
  ex=$(sed 's/^exec=\([0-9]*\) .* total= *\([0-9.]*\)s.*/\2 \1/' "$res/e6_${v}_execs.txt" | sort -g | tail -1 | cut -d' ' -f2)
  python3 experiments/eventlog_summary.py "/tmp/e6-$v.evlog.json" --plan "$ex" > "$res/e6_${v}_final_plan.txt"
done
cat "$res/e6.csv"
