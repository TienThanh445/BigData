"""Print the inferred payload schema of each event type from a small raw sample.

Used to choose the explicit StructTypes in jobs/silver/schemas.py (inference only on a
sample, never on the full dataset). Run in the Spark image (local mode):
  docker run --rm -v "$PWD:/w" localhost:5000/gh-spark:0.1 /opt/spark/bin/spark-submit \
    /w/scripts/print_payload_schemas.py /w/sample/2025-03-12/2025-03-12-15.json.gz
"""
import sys

from pyspark.sql import SparkSession, functions as F

TYPES = ["PushEvent", "PullRequestEvent", "IssuesEvent", "IssueCommentEvent", "ForkEvent", "WatchEvent"]

spark = SparkSession.builder.master("local[4]").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
raw = spark.read.json(sys.argv[1])
print("=== ENVELOPE ===")
raw.drop("payload").printSchema()
counts = {r["type"]: r["count"] for r in raw.groupBy("type").count().collect()}
print("=== COUNTS ===", counts)
for t in TYPES:
    payload = raw.where(F.col("type") == t).select(F.to_json("payload").alias("p"))
    print(f"=== {t} ===")
    spark.read.json(payload.rdd.map(lambda r: r.p)).printSchema()
