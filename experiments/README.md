# Thí nghiệm E1–E8

Điều kiện chuẩn: giữ cố định cho mọi lần đo, chỉ đổi biến của thí nghiệm đang xét.

| Thành phần | Giá trị |
|---|---|
| Cụm | k3d 1 server + 3 agent trên WSL2 (12 CPU, ~19,5 GB RAM), cùng một máy cho mọi lần đo |
| Spark | 3.5.3, Iceberg 1.6.1, image `gh-spark:0.6` (E1, E3), `gh-spark:0.7` (E2, E4–E6: thêm `jobs/experiments/scale_query.py`, các job khác giữ nguyên), `gh-spark:0.8` (E4b: thêm `jobs/experiments/bronze_scale.py`), `gh-spark:0.9` (E7: thêm `jobs/experiments/e7_compaction.py`) |
| Executor | 4 × (1 core, heap 2 GB + overhead 1 GB); driver 1 core, 1,5 GB (biến `EXEC_MEM`, `DRIVER_MEM`, `EXTRA_CONF="spark.executor.memoryOverhead: 1g"` của `scripts/submit.sh`). Riêng E4 đổi số executor. Pipeline dữ liệu dùng heap 3 GB + overhead mặc định 384 MB. Với overhead mặc định, executor 2 GB bị OOM-kill khi ghi Parquet (bộ đệm nén nằm ngoài heap) (02/12/2026) |
| Batch đọc Parquet | 1.024 dòng cho cả reader Parquet của Spark (`spark.sql.parquet.columnarReaderBatchSize`) và reader Iceberg (read option `batch-size`), đặt trong `jobs/experiments/e1_formats.py`. Mặc định 4.096 và 5.000: batch của Iceberg nằm ngoài heap, và 5.000 dòng `payload` dài làm executor bị OOM-kill (02/12/2026) |
| Trino | 476, 1 pod; scale về 0 khi đo Spark |
| Dữ liệu | E1: 2025-03-03→04 (11,68M event). E3, E4, E5, E6: tuần 03-03→09 (39,1M event). E2: 03-03→04, 03-03→11, 03-03→23 |
| Lặp | Mỗi cấu hình chạy 3 lần; báo cáo trung vị, min và max |

Trong lúc đo, máy để rảnh: không chạy job khác, không mở Superset.

| Thí nghiệm | Lệnh | Kết quả |
|---|---|---|
| E1 JSON vs Parquet vs Iceberg | `bash experiments/run_e1.sh` (khoảng 27 phút: prepare 7 phút, đo 20 phút; `SKIP_PREPARE=1` nếu bản Parquet đã có). Sau đó lấy lượng dữ liệu thực đọc: `bash scripts/get_eventlog.sh e1-formats /tmp/e1_evlog.json`, `python3 experiments/eventlog_summary.py /tmp/e1_evlog.json > experiments/results/e1_eventlog.txt`, `python3 experiments/e1_read_summary.py > experiments/results/e1_read.csv` | `results/e1.csv`, `e1_sizes.csv`, `e1_driver.log`, `e1_eventlog.txt`, `e1_read.csv`. Lần đo lỗi không có pruning: `e1_nopruning*` |
| E3 Partitioning | `EXEC_MEM=2g DRIVER_MEM=1500m EXTRA_CONF="spark.executor.memoryOverhead: 1g" TAG=0.6 bash scripts/submit.sh e3-layouts 4 jobs/experiments/e3_layouts.py` (2 phút), sau đó scale Trino lên 1 và chạy `bash experiments/run_e3.sh` (2 phút) | `results/e3.csv`, `e3_files.txt`, `e3_scan.csv`, `e3_explain/`, `e3_layouts.log` |
| E2 Quy mô dữ liệu | `bash experiments/run_e2.sh` (khoảng 4 phút) | `results/e2.csv`, `e2_<cỡ>_driver.log`, `e2_<cỡ>_execs.txt`, `e2_<cỡ>_stages.txt` |
| E4 Scale-out 1→2→4 executor | `bash experiments/run_e4.sh` (khoảng 4 phút) | `results/e4.csv`, `e4_exec<N>_*` |
| E4b Scale-out trên job nặng (bronze 1 ngày) | `bash experiments/run_e4b.sh` (khoảng 40 phút) | `results/e4b.csv`, `e4b_exec<N>_*` |
| E5 Kill executor | `bash experiments/run_e5.sh` (khoảng 5 phút). Chạy sau E4 vì lấy E4 4 executor làm mốc. Script kill một executor sau `KILL_AFTER` giây, mặc định bằng nửa trung vị E4. Hai biến thể dùng biến `OUT` và `E5_CONF`, lệnh ở `docs/experiments.md` mục E5. Dòng thời gian kill và lỗi: `python3 experiments/e5_timeline.py /tmp/<app>.evlog.json experiments/results/<OUT>_kills.csv` | `results/e5*.csv`, `e5*_kills.csv`, `e5*_timeline.txt`, `e5*_driver.log`, `e5*_execs.txt`, `e5*_stages.txt` (`e5`, `e5_fastdetect`, `e5_tuned`) |
| E5b Tắt hẳn một node | `bash experiments/run_e5_node.sh` (khoảng 25 phút). Tắt node `k3d-gh-agent-1` bằng `docker kill`, driver cố định ở `k3d-gh-agent-0`, sau mỗi lần bật lại node | `results/e5_node.csv`, `e5_node_kills.csv`, `e5_node_timeline.txt`, `e5_node_r<r>_*` |
| Trino 1 pod vs 1 coordinator + 2 worker | `bash experiments/run_trino_workers.sh single`, rồi `... workers`, cuối cùng `... restore` (khoảng 15 phút) | `results/trino_workers.csv`, `trino_<config>_pods.txt`, `trino_<config>_a02.explain.txt` |
| E6 Execution plan | `bash experiments/run_e6.sh` (khoảng 2,5 phút) | `results/e6.csv`, `e6_<variant>_plan.txt`, `e6_<variant>_final_plan.txt`, `e6_<variant>_stages.txt` |
| E7 Compaction (stretch goal) | `bash experiments/run_e7.sh` (khoảng 20 phút; cần image `gh-spark:0.9`; tắt Superset trước). Bảng `lake.exp.e7_events` được ghi 168 lần theo giờ, rồi `rewrite_data_files` (binpack, sort `repo_id`) và `expire_snapshots`; sau mỗi bước Trino đo 4 truy vấn của E3 | `results/e7.csv`, `e7_state.txt`, `e7_storage.csv`, `e7_scan.csv`, `e7_explain/`, `e7_<mode>_driver.txt` |
| E8 Iceberg schema evolution (stretch goal) | `bash experiments/run_e8.sh` (khoảng 4 phút, chỉ cần Trino). Bảng `lake.exp.e8_push_events` (PushEvent 4 ngày 03-03→06, đọc từ `bronze.gh_events`) lần lượt: thêm cột, nới kiểu int→bigint, đổi tên cột, nạp một ngày có payload đã bỏ `size`/`distinct_size` (định dạng sau 07/10/2025), xoá rồi thêm lại cột; sau mỗi bước kiểm tra file cũ không bị ghi lại và dữ liệu cũ đọc đúng | `results/e8_steps.csv`, `e8_checks.txt`, `e8_time_travel.txt`, `e8_schemas.txt`, `e8_log.txt`; bước partition evolution đã thử rồi bỏ: `e8_partition_attempt.txt` |

E2, E4, E5 và E6 cùng dùng một truy vấn: z-score tăng trưởng repo (`jobs/experiments/scale_query.py`), có 2 lần shuffle (gom theo ngày + repo, rồi window theo repo). Mỗi cấu hình là một Spark application chạy truy vấn 3 lần. Mỗi lần ghi kết quả bằng `CREATE OR REPLACE TABLE lake.exp.scale_out` và in checksum của kết quả, nhờ đó so được kết quả giữa các cấu hình. Các file `*_stages.txt` sinh bằng `python3 experiments/eventlog_summary.py <event-log> --stages`, mỗi dòng là một stage: số task, thời gian task trung vị và lớn nhất (để thấy skew), lượng shuffle, spill, task lỗi; cuối file có các lần executor được thêm hoặc bị gỡ.

Ảnh Spark UI (E4: tab Executors; E5: task `ExecutorLostFailure` và stage attempt 1; E6: tab SQL) chụp trên History Server sau khi chạy xong, xem `README.md`, mục History Server. Ảnh và số liệu trong `results/` vì vậy cùng đến từ một lần chạy.

## Ảnh Spark UI cho E4–E6 (History Server)

Chụp sau khi job đã chạy xong. Trong Ubuntu (WSL), chạy và để nguyên cửa sổ:
```bash
kubectl -n processing port-forward svc/spark-history 18080:18080
```
Mở `http://localhost:18080` trên Windows. Mọi job E2–E6 đều có tên `scale-query`, nên phải phân biệt bằng **App ID**. Tra App ID của từng lần chạy trong `results/spark_app_ids.txt`, rồi mở thẳng `http://localhost:18080/history/<App ID>/jobs/`.

| # | Application | Trang | Kết quả đúng trông thế nào | Điền vào |
|---|---|---|---|---|
| 1 | `e4-exec1`, `e4-exec2`, `e4-exec4` | Tab **Executors** | Bảng có driver và đúng 1, 2 hoặc 4 executor, mỗi executor 1 core | E4 |
| 2 | `e4-exec4` | Tab **Stages**, các stage 32–41 | Stage 32 có 30 task; các stage sau có 4–5 task | E4 (AQE gộp partition) |
| 3 | `e5-fault` | Tab **Jobs**, bật *Event Timeline* | Các mốc executor 1, 2, 3 bị gỡ (Removed) và executor 5, 6, 7 được thêm (Added) | E5 |
| 4 | `e5-fault` | Tab **Stages** | Stage 20, 21, 36, 37 xuất hiện thêm một lần với attempt 1 (retry). Stage 21 attempt 0 có task lỗi | E5 |
| 5 | `e5-fault` | Bấm vào stage 21 (attempt 0), cuộn xuống bảng Tasks | Task có Errors `ExecutorLostFailure` và `FetchFailed ... ExecutorDeadException` | E5 |
| 6 | `e5-fault` | Tab **Executors**, chọn hiện cả executor đã chết | Executor 1, 2, 3 có Status Dead; executor 5, 6, 7 Active | E5 |
| 7 | `e6-base` | Tab **SQL / DataFrame**, query ID 12. Đây là lần chạy 3; trang chỉ ghi `sql at NativeMethodAccessorImpl.java:0`, nên tìm theo ID, và đó là một trong 3 query lâu nhất | Sơ đồ DAG có 3 khối Exchange, các khối AQEShuffleRead và khối AppendData (ghi Iceberg); mở *Details* để thấy plan | E6 |
| 8 | `e6-base` | Tab **Stages**, bấm stage 34 | Bảng *Summary Metrics*: Duration Median và Max gần bằng nhau (không skew) | E6 |
| 9 | `e6-prefilter` | Tab **SQL / DataFrame**, query ID 12 | DAG có **hai** khối Scan `lake.silver.events` và một BroadcastHashJoin LeftSemi | E6 |

Ảnh terminal cho bảng số (chạy ở gốc repo, trong Ubuntu): `cat experiments/results/e2.csv` (E2), `cat experiments/results/e4.csv` (E4), `cat experiments/results/e5.csv experiments/results/e5_tuned.csv experiments/results/e5_timeline.txt` (E5), `cat experiments/results/e6.csv` (E6).

Biểu đồ cho báo cáo (E1–E7, file SVG vào `experiments/figures/`, chỉ cần Python, chạy được cả trên Windows): `python experiments/plot_results.py`.

Kết quả và diễn giải: `docs/experiments.md`. Theo dõi RAM và dung lượng trống trong lúc đo: `results/mem_e1_e3.log`.
