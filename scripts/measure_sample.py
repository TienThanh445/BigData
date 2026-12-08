"""Measure a folder of GH Archive hourly files (*.json.gz).

Usage:  python -I scripts/measure_sample.py sample/2025-03-12 [more folders ...]

Prints per-folder: file count, compressed / uncompressed size, event count,
bad lines, events per event type, and the share of PushEvent / PR / Issue
events that still carry fields GitHub removed on 2025-10-07
(payload.commits, payload.size, author_association).
"""
import collections
import gzip
import json
import pathlib
import sys


def measure(folder: pathlib.Path) -> None:
    files = sorted(folder.glob("*.json.gz"))
    gz_bytes = raw_bytes = events = bad = 0
    types = collections.Counter()
    push_total = push_commits = push_size = 0
    assoc_total = assoc_present = 0
    for f in files:
        gz_bytes += f.stat().st_size
        with gzip.open(f, "rb") as fh:
            for line in fh:
                raw_bytes += len(line)
                try:
                    ev = json.loads(line)
                except ValueError:
                    bad += 1
                    continue
                events += 1
                t = ev.get("type")
                types[t] += 1
                p = ev.get("payload") or {}
                if t == "PushEvent":
                    push_total += 1
                    push_commits += "commits" in p
                    push_size += "size" in p
                obj = p.get("pull_request") or p.get("issue") or p.get("comment")
                if isinstance(obj, dict):
                    assoc_total += 1
                    assoc_present += "author_association" in obj
    gb = 1024 ** 3
    print(f"== {folder}")
    print(f"files: {len(files)}")
    print(f"compressed: {gz_bytes / gb:.3f} GiB | uncompressed: {raw_bytes / gb:.3f} GiB "
          f"| ratio: {raw_bytes / max(gz_bytes, 1):.1f}x")
    print(f"events: {events:,} | bad lines: {bad}")
    for t, n in types.most_common():
        print(f"  {t:<32} {n:>12,}  {100 * n / max(events, 1):5.1f}%")
    if push_total:
        print(f"PushEvent with payload.commits: {100 * push_commits / push_total:.1f}% "
              f"| with payload.size: {100 * push_size / push_total:.1f}%")
    if assoc_total:
        print(f"issue/PR/comment objects with author_association: "
              f"{100 * assoc_present / assoc_total:.1f}%")


if __name__ == "__main__":
    for arg in sys.argv[1:]:
        measure(pathlib.Path(arg))
