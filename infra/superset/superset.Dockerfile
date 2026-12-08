# Superset image for the dashboards: the official 4.1.2 image + the Trino SQLAlchemy driver
# (and the Postgres driver for Superset's own metadata database). Pinned versions.
# Build & push (from WSL, repo root):
#   docker build -f infra/superset/superset.Dockerfile -t localhost:5000/gh-superset:4.1.2-1 .
#   docker push localhost:5000/gh-superset:4.1.2-1
# Pods pull it as gh-registry:5000/gh-superset:4.1.2-1 (infra/superset/superset.yaml).
FROM apache/superset:4.1.2
USER root
RUN pip install --no-cache-dir "trino[sqlalchemy]==0.340.0" "psycopg2-binary==2.9.10"
USER superset
