"""E5: line up each executor kill with what Spark saw (seconds since application start).

  python3 experiments/e5_timeline.py <event-log> experiments/results/<prefix>_kills.csv > experiments/results/<prefix>_timeline.txt

Per kill: when the pod was deleted, when the driver removed the executor (detection delay) and when its
replacement registered; then every failed task attempt with launch/end time and the root cause
(ExecutorLostFailure = task ran on the killed executor; FetchFailed = task read shuffle output from it).
"""
import csv
import json
import re
import sys
from datetime import datetime, timezone


def main():
    log, kills = sys.argv[1:3]
    ev = [json.loads(line) for line in open(log, encoding="utf-8")]
    t0 = next(e["Timestamp"] for e in ev if e["Event"] == "SparkListenerApplicationStart")
    s = lambda ms: (ms - t0) / 1000
    removed = {e["Executor ID"]: s(e["Timestamp"]) for e in ev if e["Event"] == "SparkListenerExecutorRemoved"}
    added = sorted((s(e["Timestamp"]), e["Executor ID"]) for e in ev if e["Event"] == "SparkListenerExecutorAdded")
    for k in csv.DictReader(open(kills, encoding="utf-8")):
        at = datetime.fromisoformat(k["killed_at_utc"].rstrip("Z")).replace(tzinfo=timezone.utc).timestamp() - t0 / 1000
        eid = k["killed_pod"].rsplit("-", 1)[1]
        rm = removed.get(eid)
        new = next(((t, i) for t, i in added if t > at), (float("nan"), "-"))
        print(f"run={k['run']} kill_executor={eid} killed_at={at:.1f}s removed_at={rm:.1f}s "
              f"detect_delay={rm - at:.1f}s replacement={new[1]} registered_at={new[0]:.1f}s "
              f"({new[0] - at:.1f}s after kill)")
    for e in ev:
        if e["Event"] == "SparkListenerTaskEnd" and e["Task End Reason"]["Reason"] != "Success":
            r, i = e["Task End Reason"], e["Task Info"]
            cause = re.search(r"Caused by: ([\w.]+)", r.get("Message", ""))
            print(f"failed_task stage={e['Stage ID']} attempt={e['Stage Attempt ID']} reason={r['Reason']} "
                  f"on_executor={i['Executor ID']} launch={s(i['Launch Time']):.1f}s end={s(i['Finish Time']):.1f}s "
                  f"waited={(i['Finish Time'] - i['Launch Time']) / 1000:.1f}s"
                  + (f" cause={cause.group(1).split('.')[-1]}" if cause else ""))


if __name__ == "__main__":
    main()
