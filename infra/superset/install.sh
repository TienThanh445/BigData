#!/usr/bin/env bash
# Install / reinstall Superset in namespace `serving`. Idempotent. Run from the repo root (WSL):
#   bash infra/superset/install.sh
# 1. secrets (adds SUPERSET_* keys to .env if missing), 2. database `superset` in Postgres,
# 3. ConfigMap + Deployment + Service, 4. import the exported dashboards (dashboards/*.zip) if present.
# Image: build/push first, see infra/superset/superset.Dockerfile.
set -euo pipefail
cd "$(dirname "$0")/../.."

bash infra/secrets/make-secrets.sh

# CREATE DATABASE cannot run inside a transaction/DO block, so check first.
kubectl -n storage exec -i pg-0 -- sh -s <<'EOF'
if psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc "SELECT 1 FROM pg_database WHERE datname='superset'" | grep -q 1; then
  echo "database superset exists"
else
  psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "CREATE DATABASE superset"
fi
EOF

kubectl apply -f infra/superset/superset.yaml
# Restart so a changed ConfigMap/Secret is picked up (no-op cost on first install).
kubectl -n serving rollout restart deploy/superset
kubectl -n serving rollout status deploy/superset --timeout=900s

for z in dashboards/*.zip; do
  [ -e "$z" ] || continue
  pod=$(kubectl -n serving get pod -l app=superset -o jsonpath='{.items[0].metadata.name}')
  kubectl -n serving cp "$z" "$pod:/tmp/$(basename "$z")"
  kubectl -n serving exec "$pod" -- superset import-dashboards --path "/tmp/$(basename "$z")" --username admin
  echo "imported $z"
done
echo "open: kubectl -n serving port-forward svc/superset 8088:8088  ->  http://localhost:8088 (admin, password SUPERSET_ADMIN_PASSWORD in .env)"
