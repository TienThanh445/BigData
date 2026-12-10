"""E5b: what Spark saw after a whole node was killed (seconds since the node was killed).

  python3 experiments/e5_node_timeline.py <event-log> experiments/results/e5_node_kills.csv <run> \
      >> experiments/results/e5_node_timeline.txt

Prints executor removals (and why), executors added after the kill (replacements), stage attempts that
started or ended after the kill, failed task attempts with their root cause, and task attempts that never
ended (zombie tasks of a failed stage attempt that keep an executor core busy).
"""
import csv
import json
import re
import sys
from datetime import datetime, timezone


def main():
    log, kills, run = sys.argv[1:4]
    ev = [json.loads(line) for line in open(log, encoding="utf-8")]
    k = next(r for r in csv.DictReader(open(kills, encoding="utf-8")) if r["run"] == run)
    kill_ms = datetime.fromisoformat(k["killed_at_utc"].rstrip("Z")).replace(tzinfo=timezone.utc).timestamp() * 1000
    s = lambda ms: (ms - kill_ms) / 1000
    print(f"== run {run}: node {k['node']} killed at {k['killed_at_utc']} with {k['executors_on_node']} executors; "
          f"Kubernetes marked it NotReady after {k['node_notready_after_s']}s")
    ended = {e["Task Info"]["Task ID"] for e in ev if e["Event"] == "SparkListenerTaskEnd"}
    for e in ev:
        n = e["Event"]
        if n == "SparkListenerExecutorRemoved" and e["Timestamp"] > kill_ms:
            print(f"{s(e['Timestamp']):7.1f}s executor_removed id={e['Executor ID']} reason={e['Removed Reason']}")
        elif n == "SparkListenerExecutorAdded" and e["Timestamp"] > kill_ms:
            print(f"{s(e['Timestamp']):7.1f}s executor_added id={e['Executor ID']} (replacement)")
        elif n == "SparkListenerStageCompleted":
            i = e["Stage Info"]
            if i.get("Completion Time", 0) > kill_ms:
                fail = i.get("Failure Reason", "").split("\n")[0][:80]
                print(f"{s(i['Completion Time']):7.1f}s stage_end stage={i['Stage ID']} attempt={i['Stage Attempt ID']} "
                      f"started={s(i['Submission Time']):.1f}s tasks={i['Number of Tasks']}" + (f" FAILED {fail}" if fail else ""))
        elif n == "SparkListenerTaskEnd" and e["Task End Reason"]["Reason"] != "Success":
            r, i = e["Task End Reason"], e["Task Info"]
            cause = re.search(r"Caused by: ([\w.]+)", r.get("Message", ""))
            print(f"{s(i['Finish Time']):7.1f}s failed_task stage={e['Stage ID']} attempt={e['Stage Attempt ID']} "
                  f"reason={r['Reason']} on_executor={i['Executor ID']} launched={s(i['Launch Time']):.1f}s"
                  + (f" cause={cause.group(1).split('.')[-1]}" if cause else ""))
        elif n == "SparkListenerTaskStart" and e["Task Info"]["Task ID"] not in ended:
            i = e["Task Info"]
            print(f"{s(i['Launch Time']):7.1f}s never_ended_task stage={e['Stage ID']} attempt={e['Stage Attempt ID']} "
                  f"index={i['Index']} on_executor={i['Executor ID']}")
    added = [e for e in ev if e["Event"] == "SparkListenerExecutorAdded" and e["Timestamp"] > kill_ms]
    print(f"replacement executors registered after the kill: {len(added)}")


if __name__ == "__main__":
    main()
