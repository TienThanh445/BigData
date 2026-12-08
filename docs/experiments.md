# Kết quả thí nghiệm

Điều kiện chuẩn của mọi lần đo ở `experiments/README.md`: Spark image `gh-spark:0.6` (E1, E3) và `gh-spark:0.7` (E2, E4–E6), 4 executor × (1 core, heap 2 GB + overhead 1 GB), Trino 476 một pod. Mỗi cấu hình chạy 3 lần; bảng ghi **trung vị**, các file CSV có đủ cả 3 lần. Mọi số dưới đây lấy từ `experiments/results/`.

## E1 — JSON thô vs Parquet vs Iceberg

**Dữ liệu:** 2 ngày 2025-03-03 → 04, 11.683.140 event (48 file raw). Cùng 11 cột (phong bì event + `payload` dạng chuỗi) được đọc từ 4 nguồn:

| Định dạng | Nguồn |
|---|---|
| `json_gz` | File GH Archive gốc trong `gharchive-raw`, đọc bằng schema phong bì tường minh (không suy schema) |
| `parquet_snappy` | Parquet thường, ghi từ bronze, codec snappy (mặc định của Spark) |
| `parquet_zstd` | Như trên, codec zstd: tách ảnh hưởng của codec khỏi ảnh hưởng của table format |
| `iceberg_zstd` | Chính bảng `lake.bronze.gh_events` (zstd, sắp xếp theo `event_type, created_at`), lọc partition `source_date` |

**Lệnh chạy lại:**
```bash
bash experiments/run_e1.sh                                          # e1.csv, e1_sizes.csv, e1_driver.log
bash scripts/get_eventlog.sh e1-formats /tmp/e1_evlog.json
python3 experiments/eventlog_summary.py /tmp/e1_evlog.json > experiments/results/e1_eventlog.txt
python3 experiments/e1_read_summary.py > experiments/results/e1_read.csv  # thời gian + byte thực đọc
```
Code: `jobs/experiments/e1_formats.py`.

### Dung lượng (`e1_sizes.csv`)

| Định dạng | Dung lượng | Số file | So với JSON gz |
|---|---|---|---|
| json_gz | 5,77 GiB | 48 | 1,00 |
| parquet_snappy | 8,64 GiB | 45 | **1,50** |
| parquet_zstd | 3,94 GiB | 46 | 0,68 |
| iceberg_zstd | 3,93 GiB | 48 | 0,68 |

Parquet snappy **lớn hơn** JSON gzip 50 %. Phần lớn dung lượng nằm ở cột `payload`: đây là một chuỗi JSON dài, kiểu dữ liệu mà định dạng cột không giúp được gì, và snappy nén yếu hơn gzip. Đổi sang zstd thì nhỏ hơn JSON gz 32 %. Iceberg zstd gần bằng Parquet zstd, vì bên dưới Iceberg vẫn là file Parquet; metadata của Iceberg nằm ngoài các con số này.

### Thời gian truy vấn (`e1.csv`, trung vị 3 lần, giây)

| Truy vấn | json_gz | parquet_snappy | parquet_zstd | iceberg_zstd |
|---|---|---|---|---|
| `scan_all`: đọc mọi dòng và các cột lớn | 106,93 | 45,20 | 41,60 | **40,28** |
| `count_by_type`: GROUP BY event_type | 39,11 | 1,52 | 0,94 | **0,68** |
| `one_repo`: lọc `microsoft/vscode` | 38,51 | 1,27 | **0,71** | 0,89 |
| `fork_events`: lọc ForkEvent | 22,77 | 1,02 | 0,86 | **0,49** |
| `distinct_actor`: COUNT DISTINCT actor_id | 40,39 | 2,05 | 1,48 | **1,34** |

Kết quả của mỗi truy vấn giống hệt nhau trên cả 4 định dạng: 11.683.140 dòng, 1.339 event của vscode, 121.992 ForkEvent, 1.293.754 actor.

### Throughput khi quét toàn bộ, và lượng dữ liệu thực đọc (`e1_read.csv`)

| Định dạng | Dòng/giây (`scan_all`) | Byte đọc (`scan_all`) | MiB/s | Byte đọc với 4 truy vấn còn lại |
|---|---|---|---|---|
| json_gz | 109 nghìn | 5,77 GiB | 55 | 5,77 GiB **mỗi truy vấn** |
| parquet_snappy | 258 nghìn | 8,48 GiB | 192 | 0,00–0,20 GiB |
| parquet_zstd | 281 nghìn | 3,84 GiB | 95 | 0,00–0,11 GiB |
| iceberg_zstd | 290 nghìn | 3,82 GiB | 97 | 0,00–0,10 GiB |

**Nhận xét:**
- **JSON phải đọc và parse toàn bộ** cho mọi truy vấn: luôn 5,77 GiB và 38–40 s, kể cả khi chỉ cần một cột. File `.gz` không chia nhỏ được, nên mỗi file là một task: 48 file cho 49–53 task, kể cả task của bước gộp. `fork_events` nhanh hơn (22,8 s) vì bộ lọc đẩy xuống được trình đọc JSON, nên chỉ những dòng khớp mới được chuyển thành dòng Spark. Tuy vậy vẫn phải giải nén và quét hết.
- **Parquet chỉ đọc các cột cần.** `count_by_type` chỉ đọc cột `event_type`, cột này được mã hoá dictionary nên gần như không tốn byte nào; kết quả nhanh hơn JSON 26–58 lần. Riêng `scan_all` phải đọc cả `payload`, nên chỉ nhanh hơn JSON 2,4–2,7 lần.
- **Codec ảnh hưởng ít đến tốc độ.** Snappy giải nén nhanh hơn nhưng phải đọc nhiều byte hơn (192 MiB/s so với 95 MiB/s, mà tổng thời gian vẫn chậm hơn zstd). Trên cụm này, zstd thắng ở cả dung lượng lẫn thời gian.
- **Iceberg so với Parquet zstd** (cùng codec, cùng thứ tự dòng): ngang nhau với `scan_all` và `one_repo`, nhanh hơn với `fork_events` (0,49 s so với 0,86 s) và `count_by_type`. Một nguyên nhân có thể là Iceberg lấy min/max của từng file trong manifest để bỏ qua file ngay từ khi lập kế hoạch, mà dữ liệu bronze lại được sắp theo `event_type`. Chênh lệch ở đây chỉ vài trăm mili giây, nên lợi thế lớn hơn của Iceberg nằm ở chỗ khác: lọc partition theo metadata, ghi đè từng partition, snapshot. Xem bài học dưới đây.

### Bài học: phép lọc partition sai kiểu làm mất pruning (`e1_nopruning*.{csv,txt}`)

Ở lần đo đầu tiên, bảng Iceberg được lọc bằng `source_date.isin(["2025-03-03", "2025-03-04"])`. Danh sách ngày ở dạng chuỗi, nên Spark phải ép cột DATE sang chuỗi để so sánh. Điều kiện có ép kiểu trên cột thì không đẩy xuống Iceberg được: **Iceberg đọc cả 21 ngày** rồi Spark mới lọc. Kết quả vẫn đúng, nhưng:

| | Lọc bằng chuỗi (sai) | Lọc bằng DATE (đúng) |
|---|---|---|
| Dòng đọc khi `scan_all` | 117.726.695 | 11.683.140 |
| Byte đọc khi `scan_all` | 33,38 GiB | 3,82 GiB |
| Số task | 343 | 49 |
| `scan_all` | 123,39 s | 40,28 s |
| `count_by_type` / `one_repo` | 6,01 s / 10,41 s | 0,68 s / 0,89 s |

Bằng chứng nằm ở `e1_nopruning_eventlog.txt` (số dòng và số byte của từng truy vấn). Lỗi đã sửa trong `e1_formats.py`: lọc bằng giá trị `datetime.date`.

### Sự cố khi chạy E1 và cách xử lý (02/12/2026)

- Với overhead mặc định 384 MB, executor 2 GB bị OOM-kill khi ghi Parquet. Đã nâng overhead lên 1 GB.
- Reader của Iceberg giữ mỗi batch 5.000 dòng ngoài heap. Gặp `payload` dài, executor bị OOM-kill nhiều lần, luôn ở cùng một task, rồi job thất bại. Log của lần chạy này không còn, vì pod driver đã bị thay. Đã đặt batch 1.024 dòng cho **cả hai** reader Parquet để so sánh công bằng.

## E3 — So sánh 3 cách partition

**Dữ liệu:** `lake.silver.events` của tuần 2025-03-03 → 09 (39.099.563 event, không có `payload`), ghi lại thành 3 bảng Iceberg. Ba bảng chỉ khác nhau ở partition spec; giống nhau ở codec zstd và kích thước file mục tiêu 256 MB.

| Layout | Partition spec |
|---|---|
| L1 `e3_l1_days` | `days(created_at)` |
| L2 `e3_l2_month_bucket` | `months(created_at), bucket(16, repo_id)` |
| L3 `e3_l3_days_type` | `days(created_at), event_type` |

Ba bảng được tạo bằng image `gh-spark:0.5`. File `e3_layouts.py` trong image này giống hệt bản trong image 0.6. CTAS ghi theo partition nên không giữ thứ tự `repo_id` của silver.

**Lệnh chạy lại:**
```bash
EXEC_MEM=2g DRIVER_MEM=1500m EXTRA_CONF="spark.executor.memoryOverhead: 1g" TAG=0.6 \
  bash scripts/submit.sh e3-layouts 4 jobs/experiments/e3_layouts.py
kubectl -n serving scale deploy/trino-coordinator --replicas=1
bash experiments/run_e3.sh      # e3.csv, e3_files.txt, e3_scan.csv, e3_explain/
# so sánh thêm: cùng truy vấn one_repo trên silver.events (sắp theo repo_id)
echo "EXPLAIN ANALYZE SELECT event_type, count(*) FROM lake.silver.events WHERE created_at >= TIMESTAMP '2025-03-03 00:00:00 UTC' AND created_at < TIMESTAMP '2025-03-10 00:00:00 UTC' AND repo_id = 41881900 GROUP BY 1;" \
  | kubectl -n serving exec -i deploy/trino-coordinator -- trino --output-format=ALIGNED > experiments/results/e3_explain/one_repo_silver_events.txt
```

### File và mức cân bằng (`e3_files.txt`)

| Layout | Partition | File | Tổng | TB/file | Trung vị | Nhỏ nhất | Lớn nhất |
|---|---|---|---|---|---|---|---|
| L1 ngày | 7 | 7 | 0,698 GB | 99,7 MB | 106,3 MB | 83,2 MB | 107,6 MB |
| L2 tháng + bucket | 16 | 16 | 0,737 GB | 46,0 MB | 46,1 MB | 44,3 MB | 48,3 MB |
| L3 ngày + loại | 105 | 105 | 0,836 GB | 8,0 MB | **2,5 MB** | **82 KB** | 67,6 MB |

L3 sinh ra **105 file nhỏ và lệch nhau**: file nhỏ nhất 82 KB, file lớn nhất 67,6 MB. Nguyên nhân là lượng event giữa các loại chênh nhau rất xa, PushEvent chiếm phần lớn. File nhỏ cũng nén kém hơn, nên tổng dung lượng lớn hơn L1 20 %. Với dữ liệu một năm, L3 sẽ có khoảng 365 × 15 ≈ 5.500 partition, kéo theo metadata lớn hơn và nhiều split hơn. L2 cân bằng nhất (44–48 MB/file), vì bucket theo hash chia đều repo vào 16 nhóm.

### Pruning: Trino thực đọc bao nhiêu (`e3_scan.csv`, từ `EXPLAIN ANALYZE`)

| Truy vấn | Layout | Split (file) | Dòng đọc | Physical input |
|---|---|---|---|---|
| `one_day`: 1 ngày, COUNT DISTINCT actor | L1 | **1** | 5,87M | 7,5 MB |
| | L2 | 16 | 39,10M (lọc bỏ 85 %) | 218,4 MB |
| | L3 | 15 | 5,87M | 19,8 MB |
| `one_repo`: repo_id = vscode | L1 | 7 | 39,10M (lọc bỏ 99,99 %) | 29,5 MB |
| | L2 | **1** | 2,21M | 3,6 MB |
| | L3 | 105 | 38,99M | 116,2 MB |
| `one_type`: ForkEvent | L1 | 7 | 39,10M (lọc bỏ 99 %) | 29,5 MB |
| | L2 | 16 | 39,10M (lọc bỏ 99 %) | 49,6 MB |
| | L3 | **7** | 0,39M | 15,7 MB |
| `full_agg`: GROUP BY event_type | L1 | 7 | 39,10M | 7,9 MB |
| | L2 | 16 | 39,10M | 8,4 MB |
| | L3 | 105 | 39,10M | (*) |

(*) Ở L3, `event_type` là giá trị partition. Trino báo physical input bằng đúng kích thước logic (581,8 MB), nên không dùng con số này để so sánh.

Mỗi layout chỉ cắt được dữ liệu với đúng kiểu truy vấn khớp partition của nó:
- L1 (theo ngày) lợi nhất cho truy vấn một khoảng thời gian.
- L2 (bucket theo repo) lợi nhất cho truy vấn một repo: chỉ đọc 1/16 dữ liệu.
- L3 lợi nhất cho truy vấn một loại event.

Khi truy vấn không khớp partition, L3 tệ nhất: `one_repo` phải mở cả 105 file và đọc 116 MB, gấp 4 lần L1.

### Latency (`e3.csv`, trung vị 3 lần, giây)

| Truy vấn | L1 ngày | L2 tháng + bucket | L3 ngày + loại |
|---|---|---|---|
| one_day | 0,403 | 0,387 | 0,308 |
| one_repo | 0,118 | **0,084** | 0,193 |
| one_type | 0,149 | 0,149 | **0,078** |
| full_agg | 0,102 | 0,099 | 0,082 |

Ở quy mô này (0,7 GB dữ liệu cột hẹp), mọi truy vấn đều dưới nửa giây. Phần lớn thời gian là chi phí cố định (lập kế hoạch, lên lịch split), nên chênh lệch latency nhỏ hơn nhiều so với chênh lệch byte đọc. Dù vậy, chiều hướng vẫn khớp với bảng pruning: L2 nhanh nhất cho `one_repo`, L3 nhanh nhất cho `one_type` nhưng chậm nhất cho `one_repo` vì phải xử lý 105 split. Dữ liệu lớn hơn, hoặc nhiều truy vấn chạy đồng thời, sẽ làm khoảng cách rõ hơn.

**Kết luận chọn layout:** project giữ partition theo ngày, và bên trong mỗi file của `silver.events` dữ liệu được sắp theo `repo_id`:
- Hầu hết phân tích và dashboard lọc theo thời gian.
- Số file không phình theo số loại event.
- Sắp theo `repo_id` bù một phần cho truy vấn theo repo. Cùng truy vấn `one_repo` trên cùng tuần đó của `silver.events` chỉ đọc 9,45M / 39,1M dòng (14,9 MB), so với 39,1M dòng (29,5 MB) ở L1. Lý do là Trino bỏ qua được các row group có min/max `repo_id` không chứa repo cần tìm (`e3_explain/one_repo_silver_events.txt`).

L3 không nên dùng: nó tạo vấn đề file nhỏ và lệch kích thước mà đề bài yêu cầu phân tích.

## Truy vấn dùng chung cho E2, E4, E5, E6

`jobs/experiments/scale_query.py` tính z-score tăng trưởng repo, cùng logic với `gold.repo_growth_daily` (A8):
1. Với mỗi (ngày, repo) trong khoảng ngày cần xét của `lake.silver.events`: đếm số event và số actor người thật khác nhau (`count(DISTINCT ...)`).
2. Với mỗi repo: trung bình và độ lệch chuẩn số actor của 7 ngày trước (window theo `repo_id`).
3. Giữ các (ngày, repo) có từ 10 actor trở lên, tính z.

Mỗi lần chạy ghi kết quả bằng `CREATE OR REPLACE TABLE lake.exp.scale_out`, tức một commit Iceberg trọn vẹn. Sau đó job in số dòng và checksum `sum(hash(...))` của bảng kết quả. Mỗi cấu hình là một Spark application chạy truy vấn 3 lần. Lần 1 luôn chậm hơn rõ (JVM và cache metadata còn lạnh), nên bảng dùng trung vị. Event log được tóm tắt bằng `experiments/eventlog_summary.py`: `*_execs.txt` cho từng truy vấn SQL, `*_stages.txt` cho từng stage. Application ID của từng lần chạy (để mở trên History Server): `spark_app_ids.txt`.

## E2 — Quy mô dữ liệu 10M → 50M → 100M+

**Lệnh:** `bash experiments/run_e2.sh` (khoảng 4 phút). 4 executor, cùng truy vấn, chỉ đổi khoảng ngày.

| Cỡ | Khoảng ngày | Event đọc | Thời gian, trung vị (min–max) | Throughput | Byte đọc | Shuffle ghi | Task |
|---|---|---|---|---|---|---|---|
| d2 | 03-03 → 04 | 11.683.133 | 4,91 s (3,42–11,64) | 2,38 M event/s | 0,08 GiB | 103 MB | 21 |
| d9 | 03-03 → 11 | 51.007.805 | 10,96 s (10,02–20,74) | 4,65 M event/s | 0,33 GiB | 449 MB | 54 |
| d21 | 03-03 → 23 | 117.726.613 | 27,61 s (26,92–40,17) | 4,26 M event/s | 0,75 GiB | 1.050 MB | 110 |

Nguồn: `e2.csv`. Byte đọc, shuffle và số task lấy từ lần chạy thứ 2 trong `e2_<cỡ>_execs.txt`. Kết quả lần lượt 10.006, 40.954 và 95.922 dòng; 3 lần chạy của mỗi cỡ cho cùng checksum.

**Nhận xét:**
- **Từ 50M event trở lên, thời gian gần tuyến tính theo dữ liệu.** Dữ liệu tăng 2,3 lần (d9 → d21) thì thời gian tăng 2,5 lần, throughput giữ ở 4,3–4,7 triệu event/s.
- **Ở 11,7M event, chi phí cố định chiếm phần lớn**: lập kế hoạch, lên lịch 4 stage, commit Iceberg. Vì vậy throughput chỉ bằng khoảng một nửa. Dữ liệu tăng 4,4 lần (d2 → d9) mà thời gian chỉ tăng 2,2 lần.
- **Không tràn bộ nhớ:** cả 117,7M event chỉ đọc 0,75 GiB, vì định dạng cột chỉ đọc 5 cột cần dùng. Shuffle 1 GB không bị spill xuống đĩa với executor heap 2 GB. Số task của stage quét tăng theo dữ liệu: 9, 39 và 90, khoảng 4 task mỗi ngày (`e2_<cỡ>_stages.txt`). Với d2, 9 task chia cho 4 core chỉ được hơn 2 lượt, nên phần song song cũng ít hơn.

## E4 — Scale-out 1 → 2 → 4 executor

**Lệnh:** `bash experiments/run_e4.sh` (khoảng 4 phút). Dữ liệu tuần 03-03 → 09 (39.099.563 event), mỗi executor 1 core.

| Executor | Thời gian, trung vị (min–max) | Speedup | Hiệu suất (speedup / số executor) |
|---|---|---|---|
| 1 | 22,02 s (21,72–32,68) | 1,00 | 100 % |
| 2 | 13,49 s (12,65–20,60) | 1,63 | 82 % |
| 4 | 9,49 s (8,08–18,07) | 2,32 | 58 % |

Nguồn: `e4.csv`. Cả 9 lần chạy cho cùng 30.441 dòng và cùng checksum.

Thời gian từng stage ở lần chạy thứ 3 (`e4_exec<N>_stages.txt`, các stage của execution 12):

| Stage | 1 executor | 2 executor | 4 executor |
|---|---|---|---|
| Quét `silver.events` + gom một phần (30 task) | 7,88 s | 4,11 s | 2,93 s |
| Gom theo (ngày, repo, actor) để đếm distinct | 5,83 s (3 task) | 3,59 s (3 task) | 2,12 s (5 task) |
| Gom theo (ngày, repo) | 3,35 s (2 task) | 1,88 s (2 task) | 1,14 s (4 task) |
| Window theo repo + ghi Iceberg | 4,65 s (2 task) | 2,71 s (2 task) | 1,54 s (4 task) |
| Tổng thời gian chạy task (cộng mọi executor) | 20,6 s | 23,3 s | 29,2 s |

**Vì sao speedup thấp hơn đường lý tưởng y = n:**
- **Mỗi task chậm đi khi có nhiều executor.** Thời gian trung vị của một task quét tăng từ 0,24 s lên 0,27 s rồi 0,37 s, và tổng thời gian chạy task tăng từ 20,6 s lên 29,2 s. Cả 4 executor chạy trên cùng một laptop: dùng chung băng thông bộ nhớ và đĩa, cùng đọc từ một pod MinIO, và khi có nhiều executor thì phần lớn shuffle phải đọc qua mạng giữa các pod.
- **AQE chỉ giữ số partition xấp xỉ số core.** Sau shuffle, AQE gộp 200 partition còn khoảng (dung lượng shuffle) / (số core), tối đa 64 MB mỗi partition: còn 3 hoặc 2 partition với 1–2 core, và 5 hoặc 4 với 4 core. Các stage sau shuffle chỉ có 4–5 task, nên với 4 executor chỉ còn 1 lượt task: task nào chậm nhất thì cả stage phải chờ task đó.
- **Công việc nhỏ:** cả truy vấn chỉ tốn khoảng 21 giây CPU. Chi phí cố định mỗi lần chạy (lập kế hoạch, commit Iceberg, khoảng 1 s) chiếm tỷ lệ lớn hơn khi thời gian tổng giảm xuống.
- **Giới hạn của môi trường:** cụm k3d có 3 node agent, nhưng thực chất là các container trên một máy (WSL2 được 12 vCPU). Kết quả phản ánh chi phí điều phối của Spark và I/O dùng chung, chưa phản ánh mạng giữa nhiều máy thật.

## E5 — Kill executor khi job đang chạy

**Cách làm (`experiments/run_e5.sh`):**
- Cùng truy vấn, dữ liệu và 4 executor như mốc E4. Mốc so sánh là trung vị E4 với 4 executor: 9,49 s.
- Trong mỗi lần chạy, script chờ dòng `EQ start run=<r>` trong log driver, đợi 4 s (nửa trung vị E4, làm tròn xuống) rồi `kubectl delete pod <executor> --grace-period=0 --force`. Thao tác này giống một pod hoặc node bị sập đột ngột.
- Script theo dõi tới khi Kubernetes chạy pod executor thay thế.

Đo 3 cấu hình, mỗi cấu hình 3 lần chạy và 3 lần kill:

| Cấu hình | Trung vị | Lần 1 / 2 / 3 | Driver phát hiện mất executor sau | Executor thay thế đăng ký sau | Task đọc shuffle chờ |
|---|---|---|---|---|---|
| Mặc định (`e5`) | 92,95 s | 67,68 / 96,01 / 92,95 | 5,1–45,7 s | 6,8–16,6 s | 72,9–79,0 s |
| Poll 5 s (`e5_fastdetect`) | 92,84 s | 26,61 / 140,44 / 92,84 | 2,6–6,7 s | 4,2–8,5 s | 75,7–124,1 s |
| Poll 5 s + timeout kết nối shuffle 10 s (`e5_tuned`) | 21,40 s | 21,40 / 30,90 / 13,07 | 2,0–3,1 s | 3,6–4,8 s | 10,2 s |

Ý nghĩa các cấu hình:
- "Poll 5 s": `spark.kubernetes.executor.apiPollingInterval` và `spark.kubernetes.executor.missingPodDetectDelta` đặt 5 s, mặc định 30 s.
- "Timeout kết nối shuffle": `spark.shuffle.io.connectionTimeout`, mặc định bằng `spark.network.timeout` = 120 s.
- Tên các thuộc tính đã đối chiếu trong jar Spark 3.5.3 của image.

Nguồn số liệu:
- Thời gian chạy: `e5*.csv`.
- Mốc thời gian kill, lúc gỡ executor, executor mới và từng task lỗi: `e5*_timeline.txt` (sinh bằng `experiments/e5_timeline.py` từ event log).
- Stage chạy lại: `e5*_stages.txt`.

**Kết quả vẫn đúng.** Cả 9 lần chạy có lỗi cho cùng 30.441 dòng và checksum `-124742530850`, giống hệt E4. Số snapshot của `lake.exp.scale_out` tăng đúng 3 cho mỗi application (11 → 14, 29 → 32, 32 → 35; dòng `EQSNAP` trong `e5*_driver.log`). Mỗi lần ghi là một commit Iceberg trọn vẹn, không có snapshot dở. Lý do: Spark chạy lại phần bị mất, và Iceberg chỉ công bố snapshot khi job ghi xong.

**Spark hồi phục qua 3 cơ chế (đọc từ event log):**
1. **Thay executor.** Spark thấy số pod ít hơn yêu cầu nên xin Kubernetes pod mới. Executor mới đăng ký sau 4–17 s.
2. **Chạy lại task đang chạy trên executor chết** (`ExecutorLostFailure`), và tính lại output shuffle đã nằm trên đĩa của pod đó (`Resubmitted`). Cụm không có external shuffle service, nên mất pod là mất luôn file shuffle của nó.
3. **Chạy lại stage cha khi stage sau không đọc được shuffle** (`FetchFailed`, nguyên nhân `ExecutorDeadException`). Trong `e5_stages.txt`, stage 20 và 36 có attempt 1, rồi stage 21 và 37 chạy lại với attempt 1.

**Phần lớn thời gian mất ở hai khoảng chờ, không phải ở việc tính lại:**
- **Driver phát hiện executor chết chậm.** Pod bị xoá ngay, nhưng driver chỉ gỡ executor khi thấy pod "not found in the cluster at the polling" (lý do ghi trong event log). Với chu kỳ mặc định 30 s + 30 s, lần 1 phải chờ 45,7 s, và task trên executor chết treo 45,3 s. Poll 5 s rút còn 2–7 s, nên lần 1 giảm từ 67,7 s xuống 26,6 s.
- **Task đọc shuffle chờ hết timeout kết nối.** Task đang đọc block từ executor chết sẽ cố kết nối tới IP không còn tồn tại, cho đến khi hết timeout mới báo `FetchFailed`: 73–124 s với mặc định 120 s. Poll nhanh không giúp được khoảng chờ này (lần 2 và 3 của `e5_fastdetect` vẫn 93–140 s). Hạ timeout xuống 10 s thì task chỉ chờ 10,2 s, và cả 3 lần chạy còn 13–31 s.
- **Chênh lệch giữa các lần trong cùng cấu hình** đến từ thời điểm kill. Lần 1 chậm hơn vì JVM còn lạnh, nên mốc 4 s rơi vào stage quét: chỉ có task bị chạy lại. Ở lần 2 và 3, mốc 4 s rơi vào stage đọc shuffle, nên có thêm `FetchFailed` và stage cha phải chạy lại.

**Đánh đổi:** timeout ngắn giúp hồi phục nhanh, nhưng trên mạng chậm hoặc cụm quá tải có thể báo nhầm executor chết và gây `FetchFailed` giả. Poll API server mỗi 5 s cũng làm tăng tải cho control plane. Giá trị mặc định của Spark là lựa chọn an toàn cho cụm lớn. Project không đổi template job; cấu hình `e5_tuned` chỉ dùng để chứng minh nguyên nhân.

**Lệnh:**
```bash
bash experiments/run_e5.sh                       # mặc định -> e5*
OUT=e5_fastdetect E5_CONF=$'spark.kubernetes.executor.apiPollingInterval: 5s\nspark.kubernetes.executor.missingPodDetectDelta: 5s' bash experiments/run_e5.sh
OUT=e5_tuned E5_CONF=$'spark.kubernetes.executor.apiPollingInterval: 5s\nspark.kubernetes.executor.missingPodDetectDelta: 5s\nspark.shuffle.io.connectionTimeout: 10s' bash experiments/run_e5.sh
python3 experiments/e5_timeline.py /tmp/e5-fault.evlog.json experiments/results/e5_kills.csv > experiments/results/e5_timeline.txt
```
Mỗi lần chạy khoảng 2–5 phút.

## E6 — Phân tích execution plan (shuffle, skew)

**Lệnh:** `bash experiments/run_e6.sh` (khoảng 2,5 phút). 4 executor, dữ liệu tuần.

**Plan của truy vấn** (`e6_base_plan.txt` là plan trước khi chạy; `e6_base_final_plan.txt` là plan sau khi AQE tối ưu, giống tab SQL của Spark UI). Truy vấn có 3 Exchange (shuffle):

| Exchange | Khoá chia partition | Vì sao cần | Shuffle ghi (lần chạy 3) | Dòng sau gom một phần |
|---|---|---|---|---|
| (5) | `event_date, repo_id, actor_id (nếu không phải bot)` | `count(DISTINCT actor)`: đưa mọi bản ghi cùng (ngày, repo, actor) về một chỗ để bỏ trùng | 139,9 MB | 9,08M (từ 39,1M event) |
| (10) | `event_date, repo_id` | Đếm event và actor của từng (ngày, repo) | 82,4 MB | 7,73M |
| (15) | `repo_id` | Window 7 ngày trước của từng repo | 118,2 MB | 6,85M |

Số dòng lấy từ `Statistics(rowCount=...)` trong final plan, số byte từ `e6_base_stages.txt`.

| Stage (lần chạy 3, `e6_base_stages.txt`) | Thời gian | Task | Task trung vị | Task lâu nhất | Lâu nhất / trung vị |
|---|---|---|---|---|---|
| Quét + gom một phần | 2,69 s | 30 | 0,34 s | 0,46 s | 1,35 |
| Đếm distinct | 2,03 s | 5 | 1,91 s | 2,00 s | 1,05 |
| Gom (ngày, repo) | 1,10 s | 4 | 1,06 s | 1,07 s | 1,01 |
| Window + ghi Iceberg | 1,53 s | 4 | 1,47 s | 1,50 s | 1,02 |

**Nhận xét:**
- **Không có skew.** Ở mọi stage, task lâu nhất chỉ gấp tối đa 1,35 lần task trung vị. Dữ liệu GitHub vốn lệch: một số ít repo và bot có số event lớn hơn hẳn phần còn lại. Tuy vậy trước mỗi Exchange đều có `HashAggregate` gom một phần. Mỗi task map gửi đi nhiều nhất một dòng cho mỗi khoá, nên repo lớn không tạo ra partition khổng lồ. Thêm vào đó, các khoá shuffle có số giá trị rất lớn (hàng triệu cặp ngày–repo).
- **Shuffle tốn hơn cần thiết vì `count(DISTINCT)`.** Riêng việc đếm distinct đã cần một Exchange (5), và stage sau đó là stage nặng nhất sau stage quét. Ba lần shuffle cộng lại khoảng 340 MB, gấp 1,3 lần lượng dữ liệu đọc vào (0,25 GiB).
- **AQE gộp partition:** 200 partition shuffle mặc định được gộp còn 5, 4 và 4 (`AQEShuffleRead` trong final plan). Nhờ vậy không phải lên lịch hàng trăm task gần như rỗng.

**Thử một cách tối ưu rồi đo lại: chạy window chỉ trên các repo có thể vào kết quả** (`--variant prefilter`).

Ý tưởng: phần lớn cặp (ngày, repo) chỉ có 1–2 actor. Vậy nên lọc trước những repo từng có ít nhất 10 actor trong một ngày (semi join), rồi mới tính window. Kết quả 3 lần chạy giống hệt cách gốc (cùng checksum), nhưng **chậm hơn**:

| Variant | Trung vị (min–max) | Byte đọc | Dòng đọc | Shuffle | Task |
|---|---|---|---|---|---|
| base | 9,06 s (7,67–18,89) | 0,25 GiB | 39,1M | 340 MB | 43 |
| prefilter | 13,58 s (12,44–21,68) | 0,50 GiB | 78,2M | 481 MB | 83 |

Nguồn: `e6.csv`, `e6_<variant>_execs.txt` (lần chạy 3).

**Plan giải thích lý do** (`e6_prefilter_final_plan.txt`): có tới **hai** `BatchScan lake.silver.events`.
- Spark SQL chép thân của CTE `d` vào cả hai chỗ dùng nó, và nhánh tạo danh sách repo có thêm bộ lọc `human_actors >= 10`. Vì hai nhánh không giống nhau, Spark không dùng lại được kết quả shuffle (không có `ReusedExchange`): toàn bộ phần quét và gom bị chạy hai lần.
- AQE có đổi semi join sang `BroadcastHashJoin LeftSemi`, vì danh sách repo nhỏ. Shuffle cho window cũng giảm từ 118 MB xuống 91 MB. Nhưng phần tiết kiệm này nhỏ hơn nhiều so với phần quét và gom thêm.

**Bài học:**
- Cần đọc plan trước khi tối ưu. Phần window mà cách tối ưu nhắm tới chỉ chiếm khoảng 1,5 s trên 7,5 s.
- Phần tốn thời gian thật là quét và đếm distinct, và cách giảm đúng là không tính lại chúng mỗi lần. Project đã làm vậy: bảng `gold.repo_growth_daily` tính sẵn số liệu theo ngày cho dashboard.
- Một cách sửa khác là tính `d` một lần (cache hoặc bảng tạm) rồi mới lọc. Cách này chưa đo.

Một bài học về plan khác nằm ở E1: lọc cột partition bằng chuỗi thay vì DATE làm mất partition pruning (`e1_nopruning*`).
