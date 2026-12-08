"""Download GH Archive hourly files into MinIO (immutable raw layer).

Usage:
  python downloader.py --start 2025-03-03 --end 2025-03-23 [--workers 4]

For every hour in [start, end] (UTC, hours 0-23, not zero-padded):
  1. If s3://gharchive-raw/year=Y/month=MM/day=DD/Y-MM-DD-H.json.gz already exists
     with the same size as upstream -> "skipped" (idempotent re-runs; sha256 and line
     count come from the object metadata and an existing manifest record is kept).
     If it exists with a different size -> "conflict"; the object is never overwritten.
  2. Otherwise download to a temp file, hash it (sha256), verify gzip by counting
     lines, then upload unchanged -> "ok". HTTP 404 -> "missing". Other errors are
     retried with backoff, then reported as "error".
  3. Write one manifest record per hour (latest attempt, except as noted above) to
     s3://lakehouse/ops/ingest_manifest/date=YYYY-MM-DD/hour=H.json
     (loaded into the Iceberg table lake.ops.ingest_manifest by the bronze job).

Environment: MINIO_ENDPOINT, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY.
Exit code is 1 if any hour ended in "error" or "conflict" (the Kubernetes Job retries;
already-uploaded hours are skipped on retry).
"""
import argparse
import concurrent.futures as cf
import datetime as dt
import gzip
import hashlib
import json
import os
import sys
import tempfile
import time

import boto3
import requests
from botocore.config import Config
from botocore.exceptions import ClientError

RAW_BUCKET = "gharchive-raw"
MANIFEST_BUCKET = "lakehouse"
MANIFEST_PREFIX = "ops/ingest_manifest"
SOURCE = "https://data.gharchive.org"
RETRIES = 4


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.environ["MINIO_ENDPOINT"],
        region_name="us-east-1",
        config=Config(s3={"addressing_style": "path"}, retries={"max_attempts": 5}),
    )


def raw_key(day: dt.date, hour: int) -> str:
    return (f"year={day:%Y}/month={day:%m}/day={day:%d}/"
            f"{day:%Y-%m-%d}-{hour}.json.gz")


def head(s3, bucket: str, key: str):
    """Return head_object() of an existing object, or None if it does not exist."""
    try:
        return s3.head_object(Bucket=bucket, Key=key)
    except ClientError as e:
        if e.response["Error"]["Code"] in ("404", "NoSuchKey", "NotFound"):
            return None
        raise


def ingest_hour(s3, day: dt.date, hour: int) -> dict:
    name = f"{day:%Y-%m-%d}-{hour}.json.gz"
    url = f"{SOURCE}/{name}"
    key = raw_key(day, hour)
    rec = {"date": f"{day:%Y-%m-%d}", "hour": hour, "url": url, "object_key": key,
           "bytes": None, "sha256": None, "lines": None, "status": None,
           "error": None, "attempts": 0, "seconds": None}
    t0 = time.time()
    for attempt in range(1, RETRIES + 1):
        rec["attempts"] = attempt
        try:
            resp = requests.head(url, timeout=60, allow_redirects=True)
            if resp.status_code == 404:
                rec["status"] = "missing"
                break
            resp.raise_for_status()
            upstream = int(resp.headers["Content-Length"])
            obj = head(s3, RAW_BUCKET, key)
            if obj is not None:
                meta = obj.get("Metadata", {})
                rec.update(bytes=obj["ContentLength"], sha256=meta.get("sha256"),
                           lines=int(meta["lines"]) if "lines" in meta else None)
                if obj["ContentLength"] == upstream:
                    rec["status"] = "skipped"
                else:
                    rec["status"] = "conflict"
                    rec["error"] = f"stored {obj['ContentLength']} B != upstream {upstream} B"
                break
            with tempfile.NamedTemporaryFile(suffix=".json.gz") as tmp:
                h = hashlib.sha256()
                with requests.get(url, stream=True, timeout=120) as r:
                    r.raise_for_status()
                    for chunk in r.iter_content(1 << 20):
                        tmp.write(chunk)
                        h.update(chunk)
                tmp.flush()
                size = os.path.getsize(tmp.name)
                if size != upstream:
                    raise IOError(f"truncated download {size} B != {upstream} B")
                with gzip.open(tmp.name, "rb") as g:   # also validates the gzip stream
                    lines = sum(1 for _ in g)
                s3.upload_file(tmp.name, RAW_BUCKET, key,
                               ExtraArgs={"Metadata": {"sha256": h.hexdigest(),
                                                       "lines": str(lines)}})
            rec.update(bytes=size, sha256=h.hexdigest(), lines=lines, status="ok", error=None)
            break
        except Exception as e:  # network, gzip or S3 error -> retry with backoff
            rec["status"], rec["error"] = "error", f"{type(e).__name__}: {e}"
            time.sleep(min(60, 5 * 2 ** (attempt - 1)))
    rec["seconds"] = round(time.time() - t0, 1)
    rec["ingested_at"] = dt.datetime.now(dt.timezone.utc).isoformat()
    mkey = f"{MANIFEST_PREFIX}/date={rec['date']}/hour={hour}.json"
    # A skipped hour keeps the manifest record written when it was first ingested.
    if not (rec["status"] == "skipped" and head(s3, MANIFEST_BUCKET, mkey) is not None):
        s3.put_object(Bucket=MANIFEST_BUCKET, Key=mkey,
                      Body=json.dumps(rec).encode(), ContentType="application/json")
    return rec


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--start", required=True, type=dt.date.fromisoformat)
    p.add_argument("--end", required=True, type=dt.date.fromisoformat)
    p.add_argument("--workers", type=int, default=4)
    a = p.parse_args()

    hours = [(a.start + dt.timedelta(days=d), h)
             for d in range((a.end - a.start).days + 1) for h in range(24)]
    s3 = s3_client()
    counts, total_bytes, t0 = {}, 0, time.time()
    print(f"ingesting {len(hours)} hours {a.start}..{a.end} with {a.workers} workers", flush=True)
    with cf.ThreadPoolExecutor(a.workers) as pool:
        futures = [pool.submit(ingest_hour, s3, d, h) for d, h in hours]
        for f in cf.as_completed(futures):
            r = f.result()
            counts[r["status"]] = counts.get(r["status"], 0) + 1
            if r["status"] == "ok":
                total_bytes += r["bytes"]
            print(f"{r['date']} {r['hour']:>2} {r['status']:<8} bytes={r['bytes']} "
                  f"lines={r['lines']} {r['seconds']}s {r['error'] or ''}", flush=True)
    secs = time.time() - t0
    print(f"SUMMARY {counts} downloaded={total_bytes / 2**30:.2f} GiB in {secs:.0f}s "
          f"({total_bytes / max(secs, 1) / 1e6:.1f} MB/s)", flush=True)
    return 1 if counts.get("error") or counts.get("conflict") else 0


if __name__ == "__main__":
    sys.exit(main())
