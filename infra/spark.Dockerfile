# Shared Spark image for every job (bronze/silver/gold/analytics/experiments).
# Build & push (from WSL, repo root):
#   docker build -f infra/spark.Dockerfile -t localhost:5000/gh-spark:0.7 .
#   docker push localhost:5000/gh-spark:0.7
# Pods pull it as gh-registry:5000/gh-spark:0.7.
# Tag history (checked 02/12/2026 by diffing /opt/jobs): 0.2 ran the backfill (bronze/silver/common identical to 0.6);
# 0.3 built gold (only community_metric differed, rebuilt with 0.4 = repo code); 0.5 built the E3 tables; 0.6 ran E1/E3; 0.7 = 0.6 + experiments/scale_query.py for E2/E4-E6; 0.8 = 0.7 + experiments/bronze_scale.py for E4b (current jobs/).
FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu
USER root
ARG M=https://repo1.maven.org/maven2
# Pinned jars, verified against Maven Central SHA-1. Spark 3.5.3 ships hadoop 3.3.4 → hadoop-aws 3.3.4.
RUN set -eu; cd /opt/spark/jars; \
    for spec in \
      "org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.6.1/iceberg-spark-runtime-3.5_2.12-1.6.1.jar 889381d67a6c3538ee35aac5745d3f36208ab33a" \
      "org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar a65839fbf1869f81a1632e09f415e586922e4f80" \
      "com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar 02deec3a0ad83d13d032b1812421b23d7a961eea" \
      "org/postgresql/postgresql/42.7.3/postgresql-42.7.3.jar 24f3e9f7231428cd20eb4dde00dd3fce44e05464"; do \
      set -- $spec; f=$(basename "$1"); \
      curl -fsSL -o "$f" "$M/$1"; \
      echo "$2  $f" | sha1sum -c -; \
    done
COPY jobs/ /opt/jobs/
ENV PYTHONPATH=/opt/jobs
USER spark
