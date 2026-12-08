"""Summarise a Spark event log (download it with scripts/get_eventlog.sh).

  python experiments/eventlog_summary.py <event-log> [--last N]      # one line per SQL execution
  python experiments/eventlog_summary.py <event-log> --stages        # one line per stage attempt
                                                                     # + executor added/removed

Per SQL execution: scan type (iceberg = BatchScan, parquet / json = "Scan parquet" / "Scan json" in
the formatted plan), plan_gap (execution start -> first job, i.e. driver-side planning), total time,
tasks, executor run time, input bytes/rows, shuffle read/write and disk spill.

Per stage attempt (--stages): attempt > 0 means the stage was re-run (E5: lost shuffle output);
failed = failed task attempts with their reasons (ExecutorLostFailure, FetchFailed, ...);
task_med / task_max = median and max task run time in the stage (E6: skew when max >> median).

  python experiments/eventlog_summary.py <event-log> --plan <exec>   # final (adaptive) plan of one
                                                                     # SQL execution, as in the Spark UI
"""
import argparse
import collections
import json
import statistics

MB = 2**20


def task_metrics(e):
    m = e.get("Task Metrics") or {}
    sr = m.get("Shuffle Read Metrics", {})
    return {"run": m.get("Executor Run Time", 0),
            "in_bytes": m.get("Input Metrics", {}).get("Bytes Read", 0),
            "in_rows": m.get("Input Metrics", {}).get("Records Read", 0),
            "sh_read": sr.get("Remote Bytes Read", 0) + sr.get("Local Bytes Read", 0),
            "sh_write": m.get("Shuffle Write Metrics", {}).get("Shuffle Bytes Written", 0),
            "spill": m.get("Disk Bytes Spilled", 0)}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("log")
    ap.add_argument("--last", type=int, default=0, help="only print the last N executions")
    ap.add_argument("--stages", action="store_true", help="per stage attempt instead of per execution")
    ap.add_argument("--plan", type=int, help="print the final adaptive plan of this SQL execution id")
    a = ap.parse_args()

    ex, stage2ex = {}, {}
    st = collections.OrderedDict()          # (stage, attempt) -> info
    execs = []                              # executor added / removed events
    t_app = None
    with open(a.log, encoding="utf-8") as f:
        for line in f:
            e = json.loads(line)
            t = e["Event"]
            if t == "SparkListenerApplicationStart":
                t_app = e["Timestamp"]
            elif t.endswith("SQLExecutionStart"):
                ex[e["executionId"]] = {"t0": e["time"], "plan": e.get("physicalPlanDescription", ""),
                                        "jobs": [], "tasks": 0, "run": 0, "in_bytes": 0, "in_rows": 0,
                                        "sh_read": 0, "sh_write": 0, "spill": 0}
            elif t.endswith("SQLExecutionEnd") and e["executionId"] in ex:
                ex[e["executionId"]]["t1"] = e["time"]
            elif t.endswith("SQLAdaptiveExecutionUpdate") and e["executionId"] in ex:
                ex[e["executionId"]]["plan"] = e["physicalPlanDescription"]   # AQE re-planned it
            elif t == "SparkListenerJobStart":
                eid = e.get("Properties", {}).get("spark.sql.execution.id")
                for s in e["Stage IDs"]:
                    stage2ex[s] = int(eid) if eid is not None else None
                if eid is not None and int(eid) in ex:
                    ex[int(eid)]["jobs"].append(e["Submission Time"])
            elif t == "SparkListenerStageSubmitted":
                i = e["Stage Info"]
                st[(i["Stage ID"], i["Stage Attempt ID"])] = {
                    "name": i["Stage Name"].split(" at ")[0], "ntasks": i["Number of Tasks"],
                    "t0": i.get("Submission Time"), "t1": None, "runs": [], "failed": collections.Counter(),
                    "sh_read": 0, "sh_write": 0, "spill": 0, "in_bytes": 0}
            elif t == "SparkListenerStageCompleted":
                i = e["Stage Info"]
                k = (i["Stage ID"], i["Stage Attempt ID"])
                if k in st:
                    st[k]["t1"] = i.get("Completion Time")
                    st[k]["fail"] = i.get("Failure Reason", "")[:80]
            elif t == "SparkListenerTaskEnd":
                m = task_metrics(e)
                k = (e["Stage ID"], e["Stage Attempt ID"])
                reason = e.get("Task End Reason", {}).get("Reason", "Success")
                if k in st:
                    s = st[k]
                    if reason == "Success":
                        s["runs"].append(m["run"])
                    else:
                        s["failed"][reason] += 1
                    for key in ("sh_read", "sh_write", "spill", "in_bytes"):
                        s[key] += m[key]
                eid = stage2ex.get(e["Stage ID"])
                if eid is not None and eid in ex:
                    x = ex[eid]
                    x["tasks"] += 1
                    for key in ("run", "in_bytes", "in_rows", "sh_read", "sh_write", "spill"):
                        x[key] += m[key]
            elif t == "SparkListenerExecutorAdded":
                execs.append(f"executor_added   id={e['Executor ID']} at={(e['Timestamp'] - t_app) / 1000:.1f}s")
            elif t == "SparkListenerExecutorRemoved":
                execs.append(f"executor_removed id={e['Executor ID']} at={(e['Timestamp'] - t_app) / 1000:.1f}s "
                             f"reason={e.get('Removed Reason', '')[:100]}")

    if a.plan is not None:
        print(ex[a.plan]["plan"])
        return
    if a.stages:
        for (sid, att), s in st.items():
            dur = (s["t1"] - s["t0"]) / 1000 if s["t1"] and s["t0"] else float("nan")
            runs = s["runs"] or [0]
            failed = ",".join(f"{r}:{n}" for r, n in s["failed"].items()) or "-"
            at = (s["t0"] - t_app) / 1000 if s["t0"] and t_app else float("nan")
            print(f"stage={sid:<4} attempt={att} exec={stage2ex.get(sid)} start={at:7.1f}s dur={dur:7.2f}s "
                  f"tasks={s['ntasks']:<4} ok={len(s['runs']):<4} failed={failed} "
                  f"task_med={statistics.median(runs) / 1000:6.2f}s task_max={max(runs) / 1000:6.2f}s "
                  f"input={s['in_bytes'] / MB:8.1f}MB shuffle_r={s['sh_read'] / MB:8.1f}MB "
                  f"shuffle_w={s['sh_write'] / MB:8.1f}MB spill={s['spill'] / MB:6.1f}MB name={s['name']}")
        print("\n".join(execs))
        return

    rows = []
    for k in sorted(ex):
        x = ex[k]
        if not x["jobs"] or "t1" not in x:
            continue
        p = x["plan"]
        scan = ("iceberg" if "BatchScan" in p else "parquet" if "Scan parquet" in p
                else "json" if "Scan json" in p else "other")
        rows.append(f"exec={k:<4} scan={scan:8s} plan_gap={(min(x['jobs']) - x['t0']) / 1000:6.2f}s "
                    f"total={(x['t1'] - x['t0']) / 1000:7.2f}s tasks={x['tasks']:<5} "
                    f"exec_run={x['run'] / 1000:8.1f}s read={x['in_bytes'] / 2**30:6.2f}GiB rows={x['in_rows']} "
                    f"shuffle_r={x['sh_read'] / MB:.1f}MB shuffle_w={x['sh_write'] / MB:.1f}MB "
                    f"spill={x['spill'] / MB:.1f}MB")
    print("\n".join(rows[-a.last:] if a.last else rows))


if __name__ == "__main__":
    main()
