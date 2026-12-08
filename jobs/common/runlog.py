"""Record every job run in lake.ops.job_runs (reproducibility + experiment timings)."""
import json
import time
import uuid
from datetime import datetime, timezone

from pyspark.sql import Row, SparkSession

DDL = """
CREATE TABLE IF NOT EXISTS lake.ops.job_runs (
  run_id STRING, job STRING, params STRING, app_id STRING,
  executors INT, executor_cores INT, executor_memory STRING,
  started_at TIMESTAMP, finished_at TIMESTAMP, duration_s DOUBLE,
  rows_in BIGINT, rows_out BIGINT, status STRING, note STRING)
USING iceberg
"""


def last_added_records(spark: SparkSession, table: str) -> int:
    """Rows added by the latest snapshot of an Iceberg table (cheap: metadata only)."""
    r = spark.sql(f"SELECT summary['added-records'] AS n FROM {table}.snapshots "
                  "ORDER BY committed_at DESC LIMIT 1").first()
    return int(r.n) if r and r.n is not None else 0


class JobRun:
    """Context manager: times the job and appends one row to lake.ops.job_runs."""

    def __init__(self, spark: SparkSession, job: str, params: dict):
        self.spark, self.job, self.params = spark, job, params
        self.rows_in = 0
        self.rows_out = 0
        self.note = ""

    def __enter__(self):
        self.spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.ops")
        self.spark.sql(DDL)
        self.started = datetime.now(timezone.utc)
        self.t0 = time.time()
        return self

    def __exit__(self, exc_type, exc, tb):
        conf = self.spark.sparkContext.getConf()
        dur = time.time() - self.t0
        status = "ok" if exc_type is None else f"error: {exc_type.__name__}"
        row = Row(run_id=str(uuid.uuid4()), job=self.job, params=json.dumps(self.params, default=str),
                  app_id=self.spark.sparkContext.applicationId,
                  executors=int(conf.get("spark.executor.instances", "0")),
                  executor_cores=int(conf.get("spark.executor.cores", "1")),
                  executor_memory=conf.get("spark.executor.memory", ""),
                  started_at=self.started.replace(tzinfo=None),
                  finished_at=datetime.now(timezone.utc).replace(tzinfo=None),
                  duration_s=round(dur, 1), rows_in=int(self.rows_in), rows_out=int(self.rows_out),
                  status=status, note=self.note[:1000])
        self.spark.createDataFrame([row], self.spark.table("lake.ops.job_runs").schema) \
            .writeTo("lake.ops.job_runs").append()
        print(f"RESULT job={self.job} status={status} duration_s={dur:.1f} "
              f"rows_in={self.rows_in} rows_out={self.rows_out} {self.note}", flush=True)
        return False
