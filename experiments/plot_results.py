"""Draw the experiment charts from experiments/results/*.csv into experiments/figures/*.svg.

  python experiments/plot_results.py            # Python 3 standard library only (no matplotlib needed)

Every chart shows the median of the 3 runs (bar or line) and each run as a small dot, so the spread
(and the slow first run) stays visible. SVG inserts directly into Word (Insert > Pictures) and stays sharp.
Charts: e1_sizes, e1_query_times, e3_bytes_read, e2_data_scale, e4_speedup, e4b_speedup, e5_recovery, e5b_node,
e6_variants, e7_latency, e7_storage.
"""
import csv
import math
import os
import re
import statistics
from collections import defaultdict

RES = "experiments/results"
OUT = "experiments/figures"
# Reference categorical palette (fixed order), text inks and recessive grid.
SERIES = ["#257de0", "#f47230", "#00b894", "#f2a600"]
INK, INK2, GRID, SURFACE = "#191919", "#666666", "#e5e5e5", "#ffffff"
FONT = "font-family='Segoe UI, Helvetica, Arial, sans-serif'"


def rows(name):
    with open(os.path.join(RES, name), encoding="utf-8") as f:
        return list(csv.DictReader(f))


def fmt(v):
    if v >= 100:
        return f"{v:.0f}"
    if v >= 10:
        return f"{v:.1f}".replace(".", ",")
    return f"{v:.2f}".replace(".", ",")


def nice_ticks(vmax, n=4):
    raw = vmax / n
    mag = 10 ** math.floor(math.log10(raw))
    step = min((s * mag for s in (1, 2, 2.5, 5, 10) if s * mag >= raw))
    return [i * step for i in range(int(math.ceil(vmax / step)) + 1)]


def text(x, y, s, size=12, color=INK, anchor="start", weight="normal"):
    return (f"<text x='{x:.1f}' y='{y:.1f}' {FONT} font-size='{size}' fill='{color}' "
            f"text-anchor='{anchor}' font-weight='{weight}'>{s}</text>")


def bar(x, y0, w, y1, color):
    """Vertical bar from baseline y0 up to y1, 4px rounded data-end, square at the baseline."""
    r = min(4, w / 2, max(0, y0 - y1))
    return (f"<path d='M{x:.1f},{y0:.1f} V{y1 + r:.1f} Q{x:.1f},{y1:.1f} {x + r:.1f},{y1:.1f} "
            f"H{x + w - r:.1f} Q{x + w:.1f},{y1:.1f} {x + w:.1f},{y1 + r:.1f} V{y0:.1f} Z' fill='{color}'/>")


def axis_y(x0, x1, top, bottom, ticks, unit=""):
    out, vmax = [], ticks[-1]
    for t in ticks:
        y = bottom - (bottom - top) * t / vmax
        out.append(f"<line x1='{x0}' x2='{x1}' y1='{y:.1f}' y2='{y:.1f}' stroke='{GRID}' stroke-width='1'/>")
        out.append(text(x0 - 6, y + 4, fmt(t) + unit, 11, INK2, "end"))
    return out


def save(name, w, h, body, title, subtitle):
    head = [f"<svg xmlns='http://www.w3.org/2000/svg' width='{w}' height='{h}' viewBox='0 0 {w} {h}'>",
            f"<rect width='{w}' height='{h}' fill='{SURFACE}'/>",
            text(20, 28, title, 16, INK, weight="600"), text(20, 48, subtitle, 12, INK2)]
    os.makedirs(OUT, exist_ok=True)
    with open(os.path.join(OUT, name + ".svg"), "w", encoding="utf-8") as f:
        f.write("\n".join(["<?xml version='1.0' encoding='UTF-8'?>"] + head + body + ["</svg>"]))
    print(f"{OUT}/{name}.svg")


def legend(x, y, names):
    out = []
    for i, n in enumerate(names):
        out.append(f"<rect x='{x}' y='{y - 9}' width='10' height='10' rx='2' fill='{SERIES[i]}'/>")
        out.append(text(x + 15, y, n, 12, INK))
        x += 22 + 7.2 * len(n)
    return out


def grouped_panels(name, title, subtitle, panels, series, unit, value_of, runs_of=None):
    """Small multiples: one panel per query (own y scale), one bar per series (fixed color order)."""
    pw, ph, gap = 230, 210, 20
    w = 40 + len(panels) * (pw + gap)
    h = 120 + ph
    body = legend(20, 76, series)
    for p, (pname, plabel) in enumerate(panels):
        x0 = 60 + p * (pw + gap)
        top, bottom = 110, 110 + ph - 50
        vals = [value_of(pname, s) for s in series]
        dots = [runs_of(pname, s) if runs_of else [] for s in series]
        ticks = nice_ticks(max(vals + [d for ds in dots for d in ds]) * 1.08)
        body += axis_y(x0, x0 + pw - 30, top, bottom, ticks, unit)
        bw = (pw - 30 - 10) / len(series) - 2
        for i, v in enumerate(vals):
            bx = x0 + 5 + i * (bw + 2)
            y = bottom - (bottom - top) * v / ticks[-1]
            body.append(bar(bx, bottom, bw, y, SERIES[i]))
            body.append(text(bx + bw / 2, y - 5, fmt(v), 10, INK, "middle"))
            for d in dots[i]:
                dy = bottom - (bottom - top) * d / ticks[-1]
                body.append(f"<circle cx='{bx + bw / 2:.1f}' cy='{dy:.1f}' r='2.5' fill='{SURFACE}' "
                            f"stroke='{INK2}' stroke-width='1'/>")
        body.append(text(x0 + (pw - 30) / 2, bottom + 22, plabel, 12, INK, "middle", "600"))
    save(name, w, h, body, title, subtitle)


def single_bars(name, title, subtitle, labels, medians, runs, unit, baseline=None, color=SERIES[0], width=560):
    h, top, bottom, x0 = 340, 92, 280, 70
    x1 = width - 30
    ticks = nice_ticks(max(medians + [r for rs in runs for r in rs] + ([baseline[0]] if baseline else [])) * 1.08)
    body = axis_y(x0, x1, top, bottom, ticks, unit)
    slot = (x1 - x0) / len(labels)
    bw = min(70, slot * 0.5)
    for i, (lab, m) in enumerate(zip(labels, medians)):
        bx = x0 + slot * i + (slot - bw) / 2
        y = bottom - (bottom - top) * m / ticks[-1]
        body.append(bar(bx, bottom, bw, y, color))
        body.append(text(bx + bw / 2, y - 6, fmt(m) + unit, 11, INK, "middle"))
        for r in runs[i]:
            ry = bottom - (bottom - top) * r / ticks[-1]
            body.append(f"<circle cx='{bx + bw + 9:.1f}' cy='{ry:.1f}' r='3' fill='{SURFACE}' stroke='{INK2}' stroke-width='1.2'/>")
        for k, part in enumerate(lab.split("|")):
            body.append(text(bx + bw / 2, bottom + 18 + 14 * k, part, 11, INK, "middle"))
    if baseline:
        y = bottom - (bottom - top) * baseline[0] / ticks[-1]
        body.append(f"<line x1='{x0}' x2='{x1}' y1='{y:.1f}' y2='{y:.1f}' stroke='{INK}' stroke-width='1.5' stroke-dasharray='5 4'/>")
        # legend entry above the plot instead of a label on the line (it would cross the bars)
        body.append(f"<line x1='{x0}' x2='{x0 + 24}' y1='{top - 14}' y2='{top - 14}' stroke='{INK}' stroke-width='1.5' stroke-dasharray='5 4'/>")
        body.append(text(x0 + 30, top - 10, baseline[1], 11, INK, "start"))
    save(name, width, h, body, title, subtitle)


def line_chart(name, title, subtitle, xs, ys, runs, xlabel, xfmt, unit, ideal=None, width=560):
    h, top, bottom, x0, x1 = 340, 80, 270, 70, width - 40
    ymax = max(ys + [r for rs in runs for r in rs] + (ideal[1] if ideal else []))
    ticks = nice_ticks(ymax * 1.08)
    body = axis_y(x0, x1, top, bottom, ticks, unit)
    xmax = max(xs) * 1.05
    px = lambda v: x0 + (x1 - x0) * v / xmax
    py = lambda v: bottom - (bottom - top) * v / ticks[-1]
    if ideal:
        pts = " ".join(f"{px(x):.1f},{py(y):.1f}" for x, y in zip(*ideal[:2]))
        body.append(f"<polyline points='{pts}' fill='none' stroke='{INK2}' stroke-width='1.5' stroke-dasharray='5 4'/>")
        body.append(text(px(ideal[0][-1]) - 14, py(ideal[1][-1]) - 4, ideal[2], 11, INK2, "end"))
    pts = " ".join(f"{px(x):.1f},{py(y):.1f}" for x, y in zip(xs, ys))
    body.append(f"<polyline points='{pts}' fill='none' stroke='{SERIES[0]}' stroke-width='2'/>")
    for x, y, rs in zip(xs, ys, runs):
        for r in rs:
            body.append(f"<circle cx='{px(x) + 8:.1f}' cy='{py(r):.1f}' r='2.5' fill='{SURFACE}' stroke='{INK2}' stroke-width='1'/>")
        body.append(f"<circle cx='{px(x):.1f}' cy='{py(y):.1f}' r='5' fill='{SERIES[0]}' stroke='{SURFACE}' stroke-width='2'/>")
        body.append(text(px(x), py(y) - 10, fmt(y) + unit, 11, INK, "middle"))
        body.append(text(px(x), bottom + 18, xfmt(x), 11, INK2, "middle"))
    body.append(text((x0 + x1) / 2, bottom + 40, xlabel, 12, INK, "middle"))
    save(name, width, h, body, title, subtitle)


def by(rs, *keys, val="seconds"):
    g = defaultdict(list)
    for r in rs:
        g[tuple(r[k] for k in keys)].append(float(r[val]))
    return g


def main():
    # E1 sizes
    sz = {r["format"]: int(r["bytes"]) / 2**30 for r in rows("e1_sizes.csv")}
    fmts = ["json_gz", "parquet_snappy", "parquet_zstd", "iceberg_zstd"]
    single_bars("e1_sizes", "E1 — Dung lượng cùng 2 ngày dữ liệu (11,68M event)", "GiB, nguồn: e1_sizes.csv",
                fmts, [sz[f] for f in fmts], [[] for _ in fmts], "", width=620)

    # E1 query times (median of 3 runs, one panel per query)
    e1 = by(rows("e1.csv"), "query", "format")
    qs = [("scan_all", "scan_all"), ("count_by_type", "count_by_type"), ("one_repo", "one_repo"),
          ("fork_events", "fork_events"), ("distinct_actor", "distinct_actor")]
    grouped_panels("e1_query_times", "E1 — Thời gian truy vấn theo định dạng (Spark, 4 executor)",
                   "giây, trung vị 3 lần (cột) và từng lần (chấm); mỗi ô có thang riêng; nguồn: e1.csv",
                   qs, fmts, "s", lambda q, f: statistics.median(e1[(q, f)]), lambda q, f: e1[(q, f)])

    # E3 physical bytes read by Trino
    def mb(s):
        m = re.match(r"([0-9.]+)\s*([kMG]?B)", s)
        return float(m.group(1)) * {"B": 1 / 2**20, "kB": 1 / 1024, "MB": 1, "GB": 1024}[m.group(2)]
    e3s = {(r["query"], r["layout"]): mb(r["physical_input"]) for r in rows("e3_scan.csv")}
    lays = ["e3_l1_days", "e3_l2_month_bucket", "e3_l3_days_type"]
    names = ["L1 ngày", "L2 tháng + bucket(repo)", "L3 ngày + loại event"]
    q3 = [("one_day", "one_day"), ("one_repo", "one_repo"), ("one_type", "one_type"), ("full_agg", "full_agg")]
    grouped_panels("e3_bytes_read", "E3 — Byte Trino thực đọc theo layout partition",
                   "MB (Physical input của EXPLAIN ANALYZE); mỗi ô có thang riêng; nguồn: e3_scan.csv",
                   q3, names, "", lambda q, n: e3s[(q, lays[names.index(n)])])

    # E2 data scale
    e2 = rows("e2.csv")
    g2 = by(e2, "config")
    ev = {r["config"]: int(r["rows_in"]) / 1e6 for r in e2}
    cfg = ["d2", "d9", "d21"]
    line_chart("e2_data_scale", "E2 — Thời gian theo lượng dữ liệu (4 executor)",
               "giây, trung vị 3 lần (điểm lớn) và từng lần (chấm nhỏ); nguồn: e2.csv",
               [ev[c] for c in cfg], [statistics.median(g2[(c,)]) for c in cfg], [g2[(c,)] for c in cfg],
               "triệu event đầu vào", lambda x: f"{x:.1f}".replace(".", ",") + "M", "s")

    # E4 speedup vs ideal
    g4 = by(rows("e4.csv"), "executors")
    ex = [1, 2, 4]
    med = {n: statistics.median(g4[(str(n),)]) for n in ex}
    line_chart("e4_speedup", "E4 — Speedup khi tăng executor (tuần 03-03→09, 39,1M event)",
               "speedup = thời gian 1 executor / thời gian n executor (trung vị 3 lần); nguồn: e4.csv",
               ex, [med[1] / med[n] for n in ex], [[] for _ in ex],
               "số executor (mỗi executor 1 core)", lambda x: str(x), "×", ideal=(ex, ex, "lý tưởng y = n"))

    # E4b speedup on the bronze job of one day
    g4b = by(rows("e4b.csv"), "executors")
    medb = {n: statistics.median(g4b[(str(n),)]) for n in ex}
    line_chart("e4b_speedup", "E4b — Speedup trên job nặng: bronze 1 ngày (2,73 GiB gz, 6,0M event)",
               "speedup = thời gian 1 executor / thời gian n executor (trung vị 3 lần); nguồn: e4b.csv",
               ex, [medb[1] / medb[n] for n in ex], [[] for _ in ex],
               "số executor (mỗi executor 1 core)", lambda x: str(x), "×", ideal=(ex, ex, "lý tưởng y = n"))

    # E5 recovery: three configurations vs the E4 baseline
    base = med[4]
    labels, meds, runs = [], [], []
    for f, lab in [("e5.csv", "mặc định"), ("e5_fastdetect.csv", "poll 5 s"),
                   ("e5_tuned.csv", "poll 5 s +|timeout shuffle 10 s")]:
        v = [float(r["seconds"]) for r in rows(f)]
        labels.append(lab); meds.append(statistics.median(v)); runs.append(v)
    single_bars("e5_recovery", "E5 — Thời gian truy vấn khi kill 1 executor mỗi lần chạy",
                "giây, trung vị 3 lần (cột) và từng lần (chấm); nguồn: e5.csv, e5_fastdetect.csv, e5_tuned.csv",
                labels, meds, runs, "s", baseline=(base, f"không lỗi (E4, 4 executor): {fmt(base)}s"), width=620)

    # E5b: whole node killed, vs. one executor pod killed (E5) and no fault (run 1 of the same applications)
    en = rows("e5_node.csv")
    ok = [float(r["seconds"]) for r in en if r["run"] == "1"]
    node = [float(r["seconds"]) for r in en if r["run"] == "2"]
    pod = [float(r["seconds"]) for r in rows("e5.csv")]
    single_bars("e5b_node", "E5b — Tắt hẳn 1 node so với kill 1 pod executor",
                "giây, trung vị 3 lần (cột) và từng lần (chấm); nguồn: e5_node.csv, e5.csv",
                ["không lỗi|(lần 1, E5b)", "kill 1 pod|(E5 mặc định)", "tắt cả node|(E5b, 2/4 executor)"],
                [statistics.median(v) for v in (ok, pod, node)], [ok, pod, node], "s", width=620)

    # E6 variants
    g6 = by(rows("e6.csv"), "variant")
    vs = ["base", "prefilter"]
    single_bars("e6_variants", "E6 — Truy vấn gốc và bản thử tối ưu (lọc repo trước window)",
                "giây, trung vị 3 lần (cột) và từng lần (chấm); cùng kết quả, cùng checksum; nguồn: e6.csv",
                ["base", "prefilter"], [statistics.median(g6[(v,)]) for v in vs], [g6[(v,)] for v in vs], "s",
                width=560)

    # E7 compaction: Trino latency per maintenance step, and bytes the table occupies in MinIO
    g7 = by(rows("e7.csv"), "query", "step")
    steps = ["appended", "binpack", "sorted", "expired"]
    snames = ["168 lần ghi theo giờ", "sau binpack", "sau sort repo_id", "sau expire"]
    grouped_panels("e7_latency", "E7 — Latency Trino trước và sau compaction (tuần 03-03→09, 39,1M event)",
                   "giây, trung vị 3 lần (cột) và từng lần (chấm); mỗi ô có thang riêng; nguồn: e7.csv",
                   q3, snames, "s", lambda q, n: statistics.median(g7[(q, steps[snames.index(n)])]),
                   lambda q, n: g7[(q, steps[snames.index(n)])])
    st = {r["step"]: int(r["bytes"]) / 1e6 for r in rows("e7_storage.csv")}
    single_bars("e7_storage", "E7 — Dung lượng bảng thực chiếm trong MinIO sau từng bước",
                "MB, gồm file dữ liệu và metadata của mọi snapshot còn giữ; nguồn: e7_storage.csv",
                ["168 lần ghi|theo giờ", "sau|binpack", "sau sort|repo_id", "sau|expire"],
                [st[s] for s in steps], [[] for _ in steps], "", width=620)


if __name__ == "__main__":
    main()
