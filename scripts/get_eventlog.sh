#!/usr/bin/env bash
# Download the Spark event log of a SparkApplication from MinIO (s3a://spark-logs/events/<app-id>).
#   bash scripts/get_eventlog.sh e1-formats /tmp/e1_evlog.json
#   python experiments/eventlog_summary.py /tmp/e1_evlog.json > experiments/results/e1_eventlog.txt
# Plain text on purpose: binary output through `kubectl run -i` gets corrupted.
set -euo pipefail
name=$1; out=$2
app=$(kubectl -n processing get sparkapplication "$name" -o jsonpath='{.status.sparkApplicationId}')
echo "app=$app" >&2
script="mc alias set lake http://minio.storage:9000 \"\$MINIO_ROOT_USER\" \"\$MINIO_ROOT_PASSWORD\" >/dev/null; mc cat lake/spark-logs/events/$app"
img=docker.io/bitnamilegacy/minio-client:2025.7.21-debian-12-r3
kubectl -n storage run "evlog-$RANDOM" --rm -i --restart=Never --quiet --image=$img --overrides="$(cat <<J
{"spec":{"containers":[{"name":"c","image":"$img",
 "envFrom":[{"secretRef":{"name":"minio-creds"}}],"env":[{"name":"HOME","value":"/tmp"}],
 "command":["/bin/bash","-c",$(printf '%s' "$script" | python3 -c 'import json,sys; print(json.dumps(sys.stdin.read()))')]}]}}
J
)" > "$out"
echo "$(wc -l < "$out") events -> $out" >&2
