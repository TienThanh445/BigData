"""Join E1 timings (results/e1.csv) with what each query actually read (results/e1_eventlog.txt).

  python experiments/e1_read_summary.py [--first-exec 3] > experiments/results/e1_read.csv

e1_formats.py runs the 60 timed queries back to back, so SQL executions first-exec .. first-exec+59
of the event log are the rows of e1.csv in the same order (execution 2 is the size query on the
Iceberg files table). The script checks that each execution scanned the format of its row.
Note: "rows" is Spark's records-read metric. For JSON and Parquet it counts rows after pushed-down
filters and row-group skipping; for Iceberg it counts rows of the files it opened.
"""
import argparse
import csv
import re

SCAN = {"json_gz": "json", "parquet_snappy": "parquet", "parquet_zstd": "parquet", "iceberg_zstd": "iceberg"}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--results", default="experiments/results")
    ap.add_argument("--first-exec", type=int, default=3)
    a = ap.parse_args()

    runs = list(csv.DictReader(open(f"{a.results}/e1.csv", encoding="utf-8")))
    ev = {}
    for line in open(f"{a.results}/e1_eventlog.txt", encoding="utf-8"):
        m = dict(re.findall(r"(\w+)=\s*([\w.]+)", line))
        ev[int(m["exec"])] = m
    w = csv.writer(__import__("sys").stdout, lineterminator="\n")
    w.writerow(["run", "query", "format", "seconds", "tasks", "read_gib", "rows_read", "executor_s"])
    for i, r in enumerate(runs):
        m = ev[a.first_exec + i]
        if m["scan"] != SCAN[r["format"]]:
            raise SystemExit(f"execution {a.first_exec + i} scanned {m['scan']}, expected {r['format']}")
        w.writerow([r["run"], r["query"], r["format"], r["seconds"], m["tasks"], m["read"].removesuffix("GiB"), m["rows"],
                    m["exec_run"].removesuffix("s")])


if __name__ == "__main__":
    main()
