#!/usr/bin/env python3
"""Create the Superset dashboards on the gold tables through the Superset REST API (stdlib only).

Idempotent: reuses the Trino database and the datasets, and recreates the two dashboards and their
charts. Then exports both dashboards to dashboards/gh_dashboards.zip (importable with
`superset import-dashboards`, see infra/superset/install.sh).

Run from the repo root while a port-forward is open:
    kubectl -n serving port-forward svc/superset 8088:8088
    python3 dashboards/build_dashboards.py
Password: SUPERSET_ADMIN_PASSWORD from .env (or the environment).
"""
import http.cookiejar
import io
import json
import os
import re
import sys
import urllib.error
import urllib.parse
import urllib.request
import zipfile

BASE = os.environ.get("SUPERSET_URL", "http://localhost:8088")
DB_NAME = "Trino lake"
DB_URI = "trino://superset@trino.serving:8080/lake"
OUT_ZIP = "dashboards/gh_dashboards.zip"


def admin_password():
    if os.environ.get("SUPERSET_ADMIN_PASSWORD"):
        return os.environ["SUPERSET_ADMIN_PASSWORD"]
    with open(".env") as f:
        for line in f:
            if line.startswith("SUPERSET_ADMIN_PASSWORD="):
                return line.split("=", 1)[1].strip()
    sys.exit("SUPERSET_ADMIN_PASSWORD not found in .env")


class Api:
    def __init__(self):
        self.opener = urllib.request.build_opener(
            urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))
        self.headers = {}
        tok = self.call("POST", "/api/v1/security/login", {
            "username": "admin", "password": admin_password(), "provider": "db", "refresh": True})
        self.headers["Authorization"] = "Bearer " + tok["access_token"]
        csrf = self.call("GET", "/api/v1/security/csrf_token/")["result"]
        self.headers.update({"X-CSRFToken": csrf, "Referer": BASE})

    def call(self, method, path, body=None, raw=False):
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(BASE + path, data=data, method=method, headers=dict(self.headers))
        if data is not None:
            req.add_header("Content-Type", "application/json")
        try:
            with self.opener.open(req, timeout=300) as r:
                payload = r.read()
        except urllib.error.HTTPError as e:
            sys.exit(f"{method} {path} -> {e.code}: {e.read().decode()[:2000]}")
        return payload if raw else (json.loads(payload) if payload else {})

    def list(self, resource):
        q = urllib.parse.quote("(page:0,page_size:100)")
        return self.call("GET", f"/api/v1/{resource}/?q={q}")["result"]


# ---------- datasets ----------
PHYSICAL = ["daily_summary", "event_type_hourly", "community_metric"]
VIRTUAL = {
    # A8: best day of each repo (highest z of daily human actors vs. its own previous 7 days).
    "v_growth_peak": """
WITH best AS (
  SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY repo_id ORDER BY z DESC) AS rn
                 FROM lake.gold.repo_growth_daily WHERE NOT is_new) t
  WHERE rn = 1)
SELECT b.repo_id, b.repo_name, b.event_date AS peak_day, b.human_actors,
       round(b.base_mean, 1) AS base_mean, round(b.z, 1) AS z,
       a.stars, a.forks, a.pushes, a.prs_opened, a.issues_opened
FROM best b
JOIN lake.gold.repo_daily_activity a ON a.repo_id = b.repo_id AND a.event_date = b.event_date""",
    # Daily human actors over the 21 days for the 8 repos with the highest peak z.
    "v_growth_trajectory": """
WITH top AS (
  SELECT repo_id, max(z) AS peak_z FROM lake.gold.repo_growth_daily WHERE NOT is_new
  GROUP BY repo_id ORDER BY peak_z DESC LIMIT 8)
SELECT a.event_date, a.repo_name, a.human_actors
FROM lake.gold.repo_daily_activity a JOIN top USING (repo_id)""",
    # A9: distribution of the 72-hour issue response rate over eligible repos, in 0.1 buckets.
    "v_irr72_hist": """
SELECT format('%.1f-%.1f', b, b + 0.1) AS irr72_bucket, count(*) AS repos
FROM (SELECT floor(least(response_rate_72h, 0.999) * 10) / 10 AS b
      FROM lake.gold.community_metric WHERE eligible) t
GROUP BY b""",
}


def ensure_database(api):
    for d in api.list("database"):
        if d["database_name"] == DB_NAME:
            return d["id"]
    return api.call("POST", "/api/v1/database/", {
        "database_name": DB_NAME, "sqlalchemy_uri": DB_URI, "expose_in_sqllab": True})["id"]


def ensure_datasets(api, db_id):
    existing = {(d["schema"], d["table_name"]): d["id"] for d in api.list("dataset")}
    ids = {}
    for t in PHYSICAL:
        ids[t] = existing.get(("gold", t)) or api.call("POST", "/api/v1/dataset/", {
            "database": db_id, "schema": "gold", "table_name": t})["id"]
    for t, sql in VIRTUAL.items():
        if ("gold", t) in existing:
            ids[t] = existing[("gold", t)]
            api.call("PUT", f"/api/v1/dataset/{ids[t]}", {"sql": sql.strip()})
            api.call("PUT", f"/api/v1/dataset/{ids[t]}/refresh")
        else:
            ids[t] = api.call("POST", "/api/v1/dataset/", {
                "database": db_id, "schema": "gold", "table_name": t, "sql": sql.strip()})["id"]
    return ids


# ---------- chart form data ----------
def m_sum(col, label):
    return {"expressionType": "SIMPLE", "column": {"column_name": col}, "aggregate": "SUM",
            "label": label}


def m_sql(sql, label):
    return {"expressionType": "SQL", "sqlExpression": sql, "label": label}


def f_sql(sql):
    return {"expressionType": "SQL", "sqlExpression": sql, "clause": "WHERE"}


def big_number(metric, subheader, fmt="SMART_NUMBER", filters=()):
    return {"viz_type": "big_number_total", "metric": metric, "subheader": subheader,
            "y_axis_format": fmt, "adhoc_filters": list(filters)}


def timeseries(viz, x, metrics, grain=None, groupby=(), x_title="", y_title="", extra=None):
    fd = {"viz_type": viz, "x_axis": x, "metrics": metrics, "groupby": list(groupby),
          "adhoc_filters": [], "row_limit": 10000, "show_legend": True, "legendType": "scroll",
          "legendOrientation": "top", "rich_tooltip": True, "y_axis_format": "SMART_NUMBER",
          "x_axis_title": x_title, "x_axis_title_margin": 30 if x_title else 0,
          "y_axis_title": y_title, "y_axis_title_margin": 50 if y_title else 0,
          "y_axis_title_position": "Left", "truncateYAxis": False, "zoomable": False}
    if grain:
        fd["time_grain_sqla"] = grain
    fd.update(extra or {})
    return fd


def table(columns, order_col, filters=(), limit=50):
    return {"viz_type": "table", "query_mode": "raw", "all_columns": columns,
            "order_by_cols": [json.dumps([order_col, False])], "row_limit": limit,
            "adhoc_filters": list(filters), "table_timestamp_format": "%Y-%m-%d",
            "page_length": 0, "include_search": True, "show_cell_bars": True}


EV = m_sum("events", "events")
BOT = m_sum("bot_events", "bot events")

# (title, dataset, form_data, width, height); rows of the dashboard grid (width sums to 12)
OVERVIEW = [
    [("Tổng số event (03-03 → 03-23)", "daily_summary",
      big_number(EV, "event trong 21 ngày"), 4, 28),
     ("Tỷ lệ event của bot", "daily_summary",
      big_number(m_sql("CAST(SUM(bot_events) AS DOUBLE) / SUM(events)", "bot share"),
                 "actor có hậu tố [bot]", ".1%"), 4, 28),
     ("Số repo hoạt động trung bình mỗi ngày", "daily_summary",
      big_number(m_sql("AVG(active_repos)", "repos/day"), "repo có ít nhất 1 event"), 4, 28)],
    [("Event theo ngày", "daily_summary",
      timeseries("echarts_timeseries_line", "event_date", [EV, BOT], "P1D", y_title="events"), 6, 50),
     ("Repo hoạt động và actor (người) theo ngày", "daily_summary",
      timeseries("echarts_timeseries_line", "event_date",
                 [m_sum("active_repos", "active repos"), m_sum("human_actors", "human actors")],
                 "P1D"), 6, 50)],
    [("Event theo loại (21 ngày)", "event_type_hourly",
      timeseries("echarts_timeseries_bar", "event_type", [EV], extra={
          "orientation": "horizontal", "x_axis_sort": "events", "x_axis_sort_asc": True,
          "show_legend": False, "show_value": False}), 6, 60),
     ("Event theo giờ trong ngày (UTC)", "event_type_hourly",
      timeseries("echarts_timeseries_bar", "event_hour", [EV], x_title="giờ (UTC)",
                 extra={"show_legend": False}), 6, 60)],
    [("Event theo giờ, từng loại (UTC)", "event_type_hourly",
      timeseries("echarts_timeseries_line", "hour_ts", [EV], "PT1H", groupby=["event_type"],
                 extra={"series_limit": 6, "series_limit_metric": EV, "order_desc": True}),
      12, 60)],
]

GROWTH = [
    [("Số repo đủ điều kiện tính IRR72", "community_metric",
      big_number(m_sql("COUNT(*)", "repos"), "≥ 10 issue, ≥ 5 người mở, không ai > 50%",
                 filters=[f_sql("eligible")]), 4, 28),
     ("IRR72 gộp (issue được phản hồi trong 72 giờ)", "community_metric",
      big_number(m_sql("CAST(SUM(responded_72h) AS DOUBLE) / SUM(issues_opened)", "IRR72"),
                 "trên mọi issue của repo đủ điều kiện", ".1%", [f_sql("eligible")]), 4, 28),
     ("Số repo có ngày z ≥ 10", "v_growth_peak",
      big_number(m_sql("COUNT(*)", "repos"), "z của actor/ngày so với 7 ngày trước",
                 filters=[f_sql("z >= 10")]), 4, 28)],
    [("Repo tăng nhanh bất thường (ngày đỉnh của mỗi repo, xếp theo z)", "v_growth_peak",
      table(["repo_name", "peak_day", "human_actors", "base_mean", "z", "stars", "forks",
             "pushes", "prs_opened", "issues_opened"], "z"), 12, 70)],
    [("Quỹ đạo của 8 repo có z cao nhất (actor/ngày)", "v_growth_trajectory",
      timeseries("echarts_timeseries_line", "event_date", [m_sum("human_actors", "human actors")],
                 "P1D", groupby=["repo_name"]), 12, 60)],
    [("Phân bố IRR72 trên các repo đủ điều kiện", "v_irr72_hist",
      timeseries("echarts_timeseries_bar", "irr72_bucket", [m_sum("repos", "repos")],
                 x_title="IRR72", y_title="số repo",
                 extra={"show_legend": False, "x_axis_sort": "irr72_bucket",
                        "x_axis_sort_asc": True}), 5, 60),
     ("Cộng đồng lớn nhất theo số issue (repo đủ điều kiện)", "community_metric",
      table(["repo_name", "issues_opened", "responded_72h", "response_rate_72h",
             "median_hours_responded", "distinct_openers", "top_opener_share"],
            "issues_opened", [f_sql("eligible")]), 7, 60)],
]

DASHBOARDS = [
    ("gh-overview", "GH Archive – Tổng quan (03-03 → 03-23/2025)", OVERVIEW),
    ("gh-growth", "GH Archive – Repo tăng nhanh & cộng đồng", GROWTH),
]


def chart_uuids(api, ids):
    """Map chart id -> uuid. The chart REST API does not return uuid, the chart export does:
    one charts/<name>_<id>.yaml per chart, with a top-level `uuid:` line."""
    q = urllib.parse.quote("!(" + ",".join(map(str, ids)) + ")")
    out = {}
    with zipfile.ZipFile(io.BytesIO(api.call("GET", f"/api/v1/chart/export/?q={q}", raw=True))) as z:
        for name in z.namelist():
            m = re.search(r"/charts/.*_(\d+)\.yaml$", name)
            if m:
                out[int(m.group(1))] = re.search(r"^uuid: (\S+)$", z.read(name).decode(), re.M).group(1)
    missing = set(ids) - set(out)
    if missing:
        sys.exit(f"chart export has no uuid for charts {sorted(missing)}")
    return out


def build_dashboard(api, ds, slug, title, rows):
    for d in api.list("dashboard"):
        if d.get("slug") == slug:
            for c in api.call("GET", f"/api/v1/dashboard/{d['id']}/charts")["result"]:
                api.call("DELETE", f"/api/v1/chart/{c['id']}")
            api.call("DELETE", f"/api/v1/dashboard/{d['id']}")
    dash_id = api.call("POST", "/api/v1/dashboard/", {
        "dashboard_title": title, "slug": slug, "published": True})["id"]
    pos = {"DASHBOARD_VERSION_KEY": "v2",
           "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
           "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
           "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID", "meta": {"text": title}}}
    n = 0
    for r, row in enumerate(rows):
        row_id = f"ROW-{r}"
        pos["GRID_ID"]["children"].append(row_id)
        pos[row_id] = {"type": "ROW", "id": row_id, "children": [],
                       "parents": ["ROOT_ID", "GRID_ID"],
                       "meta": {"background": "BACKGROUND_TRANSPARENT"}}
        for name, dset, fd, width, height in row:
            fd = dict(fd, datasource=f"{ds[dset]}__table")
            chart_id = api.call("POST", "/api/v1/chart/", {
                "slice_name": name, "viz_type": fd["viz_type"], "datasource_id": ds[dset],
                "datasource_type": "table", "params": json.dumps(fd), "dashboards": [dash_id]})["id"]
            n += 1
            cid = f"CHART-{n}"
            pos[row_id]["children"].append(cid)
            pos[cid] = {"type": "CHART", "id": cid, "children": [],
                        "parents": ["ROOT_ID", "GRID_ID", row_id],
                        "meta": {"chartId": chart_id, "width": width, "height": height,
                                 "sliceName": name}}
    # Superset links layout nodes to charts by uuid on export/import. Without it, export treats every
    # chart as missing from the layout and appends all of them again in an extra row.
    uuids = chart_uuids(api, [n["meta"]["chartId"] for n in pos.values()
                              if isinstance(n, dict) and n.get("type") == "CHART"])
    for node in pos.values():
        if isinstance(node, dict) and node.get("type") == "CHART":
            node["meta"]["uuid"] = uuids[node["meta"]["chartId"]]
    api.call("PUT", f"/api/v1/dashboard/{dash_id}", {
        "position_json": json.dumps(pos),
        "json_metadata": json.dumps({"color_scheme": "supersetColors", "refresh_frequency": 0,
                                     "cross_filters_enabled": False})})
    print(f"dashboard {slug}: id={dash_id}, {n} charts -> {BASE}/superset/dashboard/{slug}/")
    return dash_id


def main():
    api = Api()
    db_id = ensure_database(api)
    ds = ensure_datasets(api, db_id)
    print(f"database id={db_id}; datasets: {ds}")
    ids = [build_dashboard(api, ds, *d) for d in DASHBOARDS]
    q = urllib.parse.quote("!(" + ",".join(map(str, ids)) + ")")
    with open(OUT_ZIP, "wb") as f:
        f.write(api.call("GET", f"/api/v1/dashboard/export/?q={q}", raw=True))
    print(f"exported -> {OUT_ZIP}")


if __name__ == "__main__":
    main()
