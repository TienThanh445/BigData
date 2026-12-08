"""End-to-end smoke test: read one raw hour from MinIO, write an Iceberg table via the JDBC catalog."""
from common.session import get_spark

spark = get_spark("smoke")
df = spark.read.text("s3a://gharchive-raw/year=2025/month=03/day=12/2025-03-12-15.json.gz")
spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.test")
df.limit(1000).writeTo("lake.test.smoke").createOrReplace()
print("SMOKE_COUNT", spark.table("lake.test.smoke").count())
spark.stop()
