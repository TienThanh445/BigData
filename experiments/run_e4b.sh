#!/usr/bin/env bash
# E4b: scale-out 1 -> 2 -> 4 executors on a CPU-heavy job: the bronze step of one raw day
# (24 .json.gz files, about 2.4 GiB gz: gunzip + JSON envelope parse + sort + Iceberg write),
# jobs/experiments/bronze_scale.py. Complements E4, whose query only reads 0.25 GiB of Parquet.
# Writes to lake.exp.bronze_scale only (never lake.bronze.*). 3 runs per configuration, one application each.
#   bash experiments/run_e4b.sh                 # DAY=2025-03-12, EXECS_LIST="1 2 4"
# Output: experiments/results/e4b.csv, e4b_exec<N>_driver.log, e4b_exec<N>_execs.txt, e4b_exec<N>_stages.txt
set -euo pipefail
TAG=${TAG:-0.8}   # 0.8 = 0.7 + jobs/experiments/bronze_scale.py (set before lib.sh, which defaults to 0.7)
source experiments/lib.sh
DAY=${DAY:-2025-03-12}
stop_trino
echo "config,executors,run,day,seconds,rows_out,checksum" > "$res/e4b.csv"
for n in ${EXECS_LIST:-1 2 4}; do
  TAG=$TAG bash scripts/submit.sh "e4b-exec$n" "$n" jobs/experiments/bronze_scale.py \
    --day "$DAY" --runs 3 | tee "$res/e4b_exec${n}_driver.log"
  sed -n "s/^EB run=\([0-9]*\) day=\([^ ]*\) seconds=\([0-9.]*\) rows_out=\([0-9]*\) checksum=\([-0-9]*\).*/bronze_day,$n,\1,\2,\3,\4,\5/p" \
    "$res/e4b_exec${n}_driver.log" >> "$res/e4b.csv"
  evlog "e4b-exec$n" "e4b_exec$n"
done
cat "$res/e4b.csv"
