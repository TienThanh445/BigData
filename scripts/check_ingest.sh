#!/usr/bin/env bash
# Check raw objects and the ingest manifest for a date range (run from WSL, repo root).
#   bash scripts/check_ingest.sh 2025-03-12 2025-03-12
# Prints, per day: number of raw objects, raw GiB, and manifest status counts; for a range, a TOTAL line.
set -euo pipefail
start=$1; end=${2:-$1}
script=$(cat <<EOF
mc alias set lake http://minio.storage:9000 "\$MINIO_ROOT_USER" "\$MINIO_ROOT_PASSWORD" >/dev/null
d=$start; n=0; to=0; tb=0; tl=0
while [ "\$d" != "\$(date -I -d "$end + 1 day")" ]; do
  y=\${d:0:4}; m=\${d:5:2}; dd=\${d:8:2}
  objs=\$(mc ls lake/gharchive-raw/year=\$y/month=\$m/day=\$dd/ | wc -l)
  bytes=\$(mc du --json lake/gharchive-raw/year=\$y/month=\$m/day=\$dd/ | sed -n 's/.*"size":\([0-9]*\).*/\1/p')
  man=\$(for f in \$(mc ls lake/lakehouse/ops/ingest_manifest/date=\$d/ | awk '{print \$NF}'); do mc cat lake/lakehouse/ops/ingest_manifest/date=\$d/\$f; echo; done)
  st=\$(echo "\$man" | grep -o '"status": "[a-z]*"' | sort | uniq -c | tr -s ' ' | tr '\n' ' ')
  lines=\$(echo "\$man" | grep -o '"lines": [0-9]*' | awk '{s+=\$2} END{print s+0}')
  awk -v d=\$d -v o=\$objs -v b=\${bytes:-0} -v s="\$st" -v l=\$lines 'BEGIN{printf "%s objects=%d raw=%.2f GiB lines=%d manifest:%s\n", d, o, b/2^30, l, s}'
  n=\$((n+1)); to=\$((to+objs)); tb=\$((tb+\${bytes:-0})); tl=\$((tl+lines))
  d=\$(date -I -d "\$d + 1 day")
done
[ \$n -gt 1 ] && awk -v o=\$to -v b=\$tb -v l=\$tl 'BEGIN{printf "TOTAL objects=%d raw=%.2f GiB lines=%d\n", o, b/2^30, l}' || true
EOF
)
kubectl -n storage run "check-ingest-$RANDOM" --rm -i --restart=Never --quiet \
  --image=docker.io/bitnamilegacy/minio-client:2025.7.21-debian-12-r3 \
  --overrides="$(cat <<J
{"spec":{"containers":[{"name":"c","image":"docker.io/bitnamilegacy/minio-client:2025.7.21-debian-12-r3",
 "envFrom":[{"secretRef":{"name":"minio-creds"}}],"env":[{"name":"HOME","value":"/tmp"}],
 "command":["/bin/bash","-c",$(printf '%s' "$script" | python3 -c 'import json,sys; print(json.dumps(sys.stdin.read()))')]}]}}
J
)"
