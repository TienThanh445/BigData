#!/usr/bin/env python3
"""Check the Superset dashboards end to end: run the query of every chart through Superset's
chart-data API (force=true, so the Superset cache is bypassed and Trino really runs it) and
time it; then run one query on the silver layer through SQL Lab.

Run from the repo root while `kubectl -n serving port-forward svc/superset 8088:8088` is open:
    python3 dashboards/check_dashboards.py
Prints one line per chart: dashboard, chart, rows returned, seconds (and the value of the
single-number charts). Result kept in dashboards/check_dashboards.txt.
"""
import json
import time
import urllib.parse

from build_dashboards import DASHBOARDS, DB_NAME, Api


def query_object(fd):
    """The query a chart runs, built from its saved form data (same columns/metrics/filters)."""
    where = " AND ".join(f"({f['sqlExpression']})" for f in fd.get("adhoc_filters", []))
    q = {"filters": [], "extras": {"where": where} if where else {},
         "row_limit": fd.get("row_limit", 10000)}
    viz = fd["viz_type"]
    if viz == "big_number_total":
        q.update(columns=[], metrics=[fd["metric"]])
    elif viz == "table":
        col, asc = json.loads(fd["order_by_cols"][0])
        q.update(columns=fd["all_columns"], metrics=[], orderby=[[col, asc]])
    else:  # echarts timeseries line/bar: x axis + group-by columns
        q.update(columns=[fd["x_axis"]] + fd.get("groupby", []), metrics=fd["metrics"])
    return q


def main():
    api = Api()
    slugs = {slug for slug, _, _ in DASHBOARDS}
    total = 0.0
    for d in api.list("dashboard"):
        if d.get("slug") not in slugs:
            continue
        for c in api.call("GET", f"/api/v1/dashboard/{d['id']}/charts")["result"]:
            fd = c["form_data"]
            ds_id = int(str(fd["datasource"]).split("__")[0])
            body = {"datasource": {"id": ds_id, "type": "table"}, "force": True,
                    "queries": [query_object(fd)], "form_data": fd,
                    "result_format": "json", "result_type": "full"}
            t0 = time.time()
            res = api.call("POST", "/api/v1/chart/data", body)["result"][0]
            dt = time.time() - t0
            total += dt
            value = f" value={list(res['data'][0].values())}" if res["rowcount"] == 1 else ""
            print(f"{d['slug']:<12} {c['slice_name'][:60]:<60} rows={res['rowcount']:>6} "
                  f"seconds={dt:5.2f}{value}")
    print(f"all charts: seconds={total:.2f}")

    db_id = next(x["id"] for x in api.list("database") if x["database_name"] == DB_NAME)
    sql = ("SELECT event_type, count(*) AS events FROM lake.silver.events "
           "WHERE event_date = DATE '2025-03-23' GROUP BY event_type ORDER BY events DESC")
    t0 = time.time()
    res = api.call("POST", "/api/v1/sqllab/execute/", {
        "database_id": db_id, "sql": sql, "runAsync": False, "schema": "silver",
        "client_id": f"chk{int(t0) % 10**6}", "json": True})
    print(f"SQL Lab on silver: rows={len(res['data'])} seconds={time.time() - t0:.2f} "
          f"top={res['data'][0]}")


if __name__ == "__main__":
    main()
