#!/usr/bin/env bash
# Submit one PySpark job to the cluster via the Spark Operator, wait, and print its result lines.
#   bash scripts/submit.sh <app-name> <executors> <jobs/...py> [job args...]
#   bash scripts/submit.sh bronze-0312 4 jobs/bronze/load_day.py --start 2025-03-12
# Env: TAG (image tag, default 0.7 = current jobs/ code; build: infra/spark.Dockerfile); EXEC_MEM (default 3g); DRIVER_MEM (default 2g); MIN_FREE_GB (disk guard, default 15); EXTRA_CONF (extra sparkConf lines "key: value", one per line).
# The rendered YAML is kept in /tmp/<app-name>.yaml for inspection.
set -euo pipefail
name=$1; execs=$2; main=$3; shift 3
# Guard (02/12/2026 incident): WSL/Docker crash when the Windows drive holding the vhdx files fills up.
# MIN_FREE_GB (default 15) applies to that drive (/mnt/d) and to the WSL root filesystem.
for fs in /mnt/d /; do
  [ -d "$fs" ] || continue
  free=$(df -BG --output=avail "$fs" | tail -1 | tr -dc '0-9')
  if [ "$free" -lt "${MIN_FREE_GB:-15}" ]; then
    echo "ABORT: only ${free} GB free on $fs (need ${MIN_FREE_GB:-15}). Free disk space first." >&2; exit 1
  fi
done
args=$(python3 -c 'import json,sys; print(json.dumps(sys.argv[1:]))' "$@")
extra=$(printf '%s\n' "${EXTRA_CONF:-}" | sed '/^$/d; s/^/    /')
out=/tmp/$name.yaml
python3 - "$name" "$execs" "$main" "$args" "${TAG:-0.7}" "$extra" > "$out" <<'PY'
import os, sys
name, execs, main, args, tag, extra = sys.argv[1:]
t = open("infra/jobs/spark-job.tmpl.yaml").read()
for k, v in {"__NAME__": name, "__EXECUTORS__": execs, "__MAIN__": main, "__ARGS__": args,
             "__TAG__": tag, "__EXEC_MEM__": os.environ.get("EXEC_MEM", "3g"),
             "__DRIVER_MEM__": os.environ.get("DRIVER_MEM", "2g")}.items():
    t = t.replace(k, v)
t = t.replace("__EXTRA_CONF__\n", extra + "\n" if extra else "")
print(t, end="")
PY

kubectl -n processing delete sparkapplication "$name" --ignore-not-found --wait=true >/dev/null
kubectl apply -f "$out"
t0=$(date +%s)
while :; do
  s=$(kubectl -n processing get sparkapplication "$name" -o jsonpath='{.status.applicationState.state}' 2>/dev/null || true)
  case "$s" in COMPLETED|FAILED|SUBMISSION_FAILED) break;; esac
  sleep 5
done
echo "STATE=$s wall_s=$(( $(date +%s) - t0 ))"
kubectl -n processing logs "$name-driver" 2>/dev/null | grep -E "^(RESULT|BRONZE|SILVER|TYPED|GOLD|E[0-9]|EQ|EB)|Traceback|Error:" || true
[ "$s" = COMPLETED ]
