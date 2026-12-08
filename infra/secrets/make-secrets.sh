#!/usr/bin/env bash
# Create/refresh Kubernetes Secrets from .env (repo root). Idempotent.
#   bash infra/secrets/make-secrets.sh
# If .env does not exist it is generated with random passwords (never committed).
set -euo pipefail
cd "$(dirname "$0")/../.."

if [ ! -f .env ]; then
  gen() { openssl rand -base64 24 | tr -dc 'A-Za-z0-9' | head -c 24; }
  sed -e "s/^MINIO_ROOT_PASSWORD=.*/MINIO_ROOT_PASSWORD=$(gen)/" \
      -e "s/^PG_PASSWORD=.*/PG_PASSWORD=$(gen)/" .env.example > .env
  chmod 600 .env
  echo "generated .env"
fi
# Keys added after the first version of .env (Superset, 05/12/2026): generate them if missing.
[ -z "$(tail -c1 .env)" ] || echo >> .env   # make sure appended keys start on a new line
for k in SUPERSET_SECRET_KEY SUPERSET_ADMIN_PASSWORD; do
  if ! grep -q "^$k=" .env; then
    echo "$k=$(openssl rand -base64 48 | tr -dc 'A-Za-z0-9' | head -c $([ $k = SUPERSET_SECRET_KEY ] && echo 42 || echo 20))" >> .env
    echo "added $k to .env"
  fi
done
set -a; . ./.env; set +a

apply_secret() {  # namespace name key=value...
  local ns=$1 name=$2; shift 2
  local args=(); for kv in "$@"; do args+=(--from-literal="$kv"); done
  kubectl -n "$ns" create secret generic "$name" "${args[@]}" --dry-run=client -o yaml | kubectl apply -f -
}

for ns in storage processing serving orchestration; do
  apply_secret "$ns" minio-creds \
    MINIO_ROOT_USER="$MINIO_ROOT_USER" MINIO_ROOT_PASSWORD="$MINIO_ROOT_PASSWORD" \
    AWS_ACCESS_KEY_ID="$MINIO_ROOT_USER" AWS_SECRET_ACCESS_KEY="$MINIO_ROOT_PASSWORD"
done
for ns in storage processing serving; do
  apply_secret "$ns" pg-creds \
    POSTGRES_USER="$PG_USER" POSTGRES_PASSWORD="$PG_PASSWORD" POSTGRES_DB="$PG_DB"
done
# Superset (namespace serving): its metadata lives in database `superset` of the same Postgres.
apply_secret serving superset-creds \
  SUPERSET_SECRET_KEY="$SUPERSET_SECRET_KEY" SUPERSET_ADMIN_PASSWORD="$SUPERSET_ADMIN_PASSWORD" \
  SUPERSET_DB_URI="postgresql+psycopg2://$PG_USER:$PG_PASSWORD@pg.storage:5432/superset"
