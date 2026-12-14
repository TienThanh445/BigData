# Kết quả thí nghiệm

Điều kiện chuẩn của mọi lần đo ở `experiments/README.md`: Spark image `gh-spark:0.6` (E1, E3) và `gh-spark:0.7` (E2, E4–E6), 4 executor × (1 core, heap 2 GB + overhead 1 GB), Trino 476 một pod. Mỗi cấu hình chạy 3 lần; bảng ghi **trung vị**, các file CSV có đủ cả 3 lần. Mọi số dưới đây lấy từ `experiments/results/`.

## E1 — JSON thô vs Parquet vs Iceberg

**Dữ liệu:** 2 ngày 2025-03-03 → 04, 11.683.140 event (48 file raw). Cùng 11 cột (các trường chung của event + `payload` dạng chuỗi) được đọc từ 4 nguồn:

| Định dạng | Nguồn |
|---|---|
| `json_gz` | File GH Archive gốc trong `gharchive-raw`, đọc bằng schema tường minh cho các trường chung (không suy schema) |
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

Mỗi lần chạy ghi kết quả bằng `CREATE OR REPLACE TABLE lake.exp.scale_out`, tức một commit Iceberg trọn vẹn. Sau đó job in số dòng và checksum `sum(hash(...))` của bảng kết quả. Mỗi cấu hình là một Spark application chạy truy vấn 3 lần. Lần 1 luôn chậm hơn rõ (JVM vừa khởi động và cache metadata còn trống), nên bảng dùng trung vị. Event log được tóm tắt bằng `experiments/eventlog_summary.py`: `*_execs.txt` cho từng truy vấn SQL, `*_stages.txt` cho từng stage. Application ID của từng lần chạy (để mở trên History Server): `spark_app_ids.txt`.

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

### E4b — Scale-out trên job nặng: bronze của một ngày (đo thêm 09/12/2026)

Truy vấn của E4 chỉ đọc 0,25 GiB và tốn khoảng 21 giây CPU, nên chi phí cố định chiếm phần lớn. E4b đo lại scale-out trên một job nặng về CPU: bước bronze của ngày 2025-03-12.
- **Dữ liệu:** 24 file `.json.gz`, 2,73 GiB đọc vào, 6.005.191 event.
- **Các bước:** giải nén, parse các trường chung của JSON, sắp theo `event_type, created_at`, ghi Iceberg.
- **Code:** `jobs/experiments/bronze_scale.py`, image `gh-spark:0.8` (bằng 0.7 cộng thêm file này). Biến đổi giống hệt `jobs/bronze/load_day.py` (dùng chung `ENVELOPE`), nhưng ghi vào bảng thử `lake.exp.bronze_scale`, không đụng `lake.bronze.*`.
- **Cấu hình:** executor 1 core, heap 2 GB như E4. Mỗi cấu hình là một application chạy 3 lần, lần nào cũng đọc lại file từ MinIO.

| Executor | Thời gian, trung vị (min–max) | Speedup | Hiệu suất |
|---|---|---|---|
| 1 | 325,92 s (325,34–346,58) | 1,00 | 100 % |
| 2 | 191,82 s (189,64–203,60) | 1,70 | 85 % |
| 4 | 105,17 s (104,77–116,79) | 3,10 | 77 % |

Nguồn: `e4b.csv`. Cả 9 lần cho cùng 6.005.191 dòng và checksum `-2249939427905`.

Stage đọc và ghi của lần chạy thứ 3 (`e4b_exec<N>_stages.txt`, `e4b_exec<N>_execs.txt`):

| | 1 executor | 2 executor | 4 executor |
|---|---|---|---|
| Thời gian task trung vị / lớn nhất | 13,96 / 18,41 s | 16,22 / 21,65 s | 17,89 / 23,44 s |
| Tổng thời gian chạy task (cộng mọi executor) | 326,1 s | 380,4 s | 416,5 s |
| Spill khi sắp xếp | 503,7 MB | 503,7 MB | 503,7 MB |

**So với E4:**
- **Speedup cao hơn hẳn:** 3,10 so với 2,32. Mỗi task tốn khoảng 14 s CPU, nên chi phí cố định (lập kế hoạch, commit Iceberg) chỉ chiếm phần rất nhỏ.
- **Không có shuffle:** mỗi file giờ là một task độc lập. Vì vậy thêm executor gần như chỉ còn chia đều 24 task.

**Vì sao vẫn chưa đạt 4:**
- **Mỗi task chậm đi khi có nhiều executor.** Thời gian task trung vị tăng 28 % (13,96 → 17,89 s). Các executor dùng chung CPU, bộ nhớ và một pod MinIO trên cùng một laptop.
- **Gzip không chia nhỏ được.** Mỗi file giờ là một task, kích thước file không đều. Với 4 executor, 24 task chạy thành 6 lượt, và lượt cuối phải chờ task chậm nhất (23,4 s).

**Lệnh:** `bash experiments/run_e4b.sh` (khoảng 40 phút, phần lớn là cấu hình 1 executor).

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
- **Chênh lệch giữa các lần trong cùng cấu hình** đến từ thời điểm kill. Lần 1 chậm hơn vì JVM vừa khởi động, nên mốc 4 s rơi vào stage quét: chỉ có task bị chạy lại. Ở lần 2 và 3, mốc 4 s rơi vào stage đọc shuffle, nên có thêm `FetchFailed` và stage cha phải chạy lại.

**Đánh đổi:** timeout ngắn giúp hồi phục nhanh, nhưng trên mạng chậm hoặc cụm quá tải có thể báo nhầm executor chết và gây `FetchFailed` giả. Poll API server mỗi 5 s cũng làm tăng tải cho control plane. Giá trị mặc định của Spark là lựa chọn an toàn cho cụm lớn. Project không đổi template job; cấu hình `e5_tuned` chỉ dùng để chứng minh nguyên nhân.

**Lệnh:**
```bash
bash experiments/run_e5.sh                       # mặc định -> e5*
OUT=e5_fastdetect E5_CONF=$'spark.kubernetes.executor.apiPollingInterval: 5s\nspark.kubernetes.executor.missingPodDetectDelta: 5s' bash experiments/run_e5.sh
OUT=e5_tuned E5_CONF=$'spark.kubernetes.executor.apiPollingInterval: 5s\nspark.kubernetes.executor.missingPodDetectDelta: 5s\nspark.shuffle.io.connectionTimeout: 10s' bash experiments/run_e5.sh
python3 experiments/e5_timeline.py /tmp/e5-fault.evlog.json experiments/results/e5_kills.csv > experiments/results/e5_timeline.txt
```
Mỗi lần chạy khoảng 2–5 phút.

### E5b — Cả một node sập khi job đang chạy (đo thêm 09/12/2026)

E5 chỉ xoá một pod executor qua API. Pod bị xoá theo cách này thì Kubernetes còn báo được cho Spark. E5b mô phỏng một máy mất điện: tắt hẳn container của node k3d bằng `docker kill k3d-gh-agent-1`.

**Cách làm (`experiments/run_e5_node.sh`):**
- **Chọn node:** node bị tắt không có PersistentVolume (MinIO, Postgres).
- **Dọn node trước khi đo:** script drain node một lần, để CoreDNS và History Server chuyển sang node khác, rồi uncordon.
- **Giữ driver ở node khác:** driver được cố định chạy trên `k3d-gh-agent-0` bằng `spark.kubernetes.driver.node.selector.kubernetes.io/hostname` (đã kiểm tra thuộc tính này có trong jar Spark 3.5.3). Như vậy trên node bị tắt chỉ có executor.
- **Mỗi lần đo là một application chạy truy vấn 2 lần:**
  - Lần 1 chạy bình thường, làm mốc.
  - Lần 2: 4 s sau `EQ start run=2` thì tắt node.
  - Application xong thì `docker start` lại node và chờ node `Ready`.
- **Lặp 3 lần.** Lần nào cũng có 2/4 executor nằm trên node bị tắt.

| Lần | Lần 1 (không lỗi) | Lần 2 (tắt node) | Node `NotReady` sau | Driver gỡ executor sau | Task đọc shuffle báo `FetchFailed` sau | Executor thay thế |
|---|---|---|---|---|---|---|
| 1 | 20,74 s | 401,66 s | 40,6 s | 141,3 s | 240,5 s và 381,1 s | không có |
| 2 | 18,15 s | 380,88 s | 30,9 s | 145,9 s | 240,2 s và 359,6 s | không có |
| 3 | 18,61 s | 405,48 s | 40,1 s | 144,4 s | 239,8 s và 383,9 s | không có |

Mốc thời gian tính từ lúc tắt node. Nguồn:
- Thời gian chạy: `e5_node.csv`.
- Thời điểm node `NotReady`: `e5_node_kills.csv`.
- Các mốc còn lại: `e5_node_timeline.txt`, sinh bằng `experiments/e5_node_timeline.py` từ event log.

**Kết quả vẫn đúng.** Cả 6 lần chạy cho 30.441 dòng và checksum `-124742530850`, giống E4. Mỗi application tăng đúng 2 snapshot (35 → 37 → 39 → 41, dòng `EQSNAP`), không có commit dở.

**Trung vị khi tắt node là 401,66 s, chậm hơn khoảng 4 lần so với kill một pod (92,95 s).** Event log cho thấy 3 nguyên nhân:
1. **Driver chỉ biết executor chết nhờ heartbeat.**
   - Khi pod bị xoá, Kubernetes còn báo cho Spark. Khi cả node chết thì pod vẫn ở trạng thái `Running` trong API server: không còn kubelet nào cập nhật nó.
   - Driver chỉ gỡ được 2 executor khi heartbeat quá hạn (`spark.network.timeout` = 120 s, cộng chu kỳ kiểm tra), tức sau 141–146 s.
   - Kubernetes đánh dấu node `NotReady` sau 31–41 s, nhưng việc này không đi tới Spark.
2. **Task đọc shuffle chờ hết timeout kết nối.** IP của node chết không còn trả lời, nên task đọc block từ đó chờ `spark.shuffle.io.connectionTimeout` (120 s), có lần chờ 2 lượt, rồi mới báo `FetchFailed` (nguyên nhân `ExecutorDeadException`).
3. **Không có executor thay thế, và một trong 2 executor còn lại bị chiếm.**
   - Sau khi gỡ executor, cả 3 lần đều không có executor mới đăng ký, khác với E5 (4–17 s).
   - Nguyên nhân khả dĩ: pod của executor cũ vẫn còn trong API server. Lệnh xoá pod không hoàn tất được khi kubelet của node đã chết, nên Spark vẫn tính các pod đó vào số executor đã có.
   - Ngoài ra, khi stage 21 lỗi, một task của lần chạy hỏng (attempt 0) vẫn treo trên một executor còn sống, đang đọc block từ node chết (`never_ended_task` trong timeline). Spark không huỷ task này, nên nó giữ luôn core của executor đó.
   - Kết quả: phần tính lại (stage 20 attempt 1, 15 task) chỉ chạy trên đúng 1 executor, sau khi executor này hết bị chặn ở 360–384 s.

**Bài học:** mất cả node tệ hơn nhiều so với mất một pod, vì Kubernetes không còn báo được gì cho Spark. Chỉ còn heartbeat và timeout mạng, cả hai đều mặc định 120 s. Các cách giảm thời gian hồi phục:
- **Timeout ngắn hơn:** `spark.network.timeout`, `spark.shuffle.io.connectionTimeout` (đã chứng minh ở `e5_tuned`).
- **Không để mất file shuffle khi mất executor:** dùng external shuffle service hoặc lưu shuffle ngoài executor, ví dụ shuffle lưu trên object storage.
- **Gỡ pod sớm hơn:** giảm `tolerationSeconds` của taint `node.kubernetes.io/unreachable` (mặc định 300 s), để Kubernetes xoá pod trên node chết sớm hơn.

**Lệnh:**
```bash
bash experiments/run_e5_node.sh        # khoảng 25 phút: 3 lần, mỗi lần ~7 phút + khởi động lại node; ghi cả e5_node_timeline.txt
```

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

## Thêm: Trino 1 pod vs 1 coordinator + 2 worker (đo 10/12/2026)

Bình thường Trino chạy 1 pod, coordinator kiêm luôn worker (`infra/trino/values.yaml`). Thí nghiệm này bật cấu hình phân tán: 1 coordinator chỉ lập kế hoạch, cộng 2 worker (`infra/trino/values-workers.yaml`).
- **Bộ nhớ:** tổng bộ nhớ truy vấn giữ nguyên 8 GB, tức 2 worker × 4 GB, heap mỗi worker 6 GB.
- **Vị trí worker:** pod anti-affinity đẩy 2 worker sang 2 node khác nhau (`k3d-gh-agent-0` và `k3d-gh-agent-2`, xem `trino_workers_pods.txt`).
- **Truy vấn:** 4 truy vấn quét toàn bộ `silver.events` (A1, A2, A5, A7), mỗi truy vấn 3 lần, lúc Spark không chạy.

| Truy vấn | 1 pod, trung vị (3 lần) | 1 + 2 worker, trung vị (3 lần) |
|---|---|---|
| A1 khối lượng theo loại | 16,6 s | 16,4 s |
| A2 số contributor khác nhau | 19,9 s | 20,5 s |
| A5 mức tập trung contributor | 7,3 s | 6,3 s |
| A7 phân bố theo thời gian | 3,5 s | 3,5 s |

Nguồn: `trino_workers.csv`. Lần 1 của mỗi truy vấn chậm hơn (cache còn trống), nên bảng dùng trung vị.

`EXPLAIN ANALYZE` của A2 (`trino_single_a02.explain.txt`, `trino_workers_a02.explain.txt`):

| | 1 pod | 1 + 2 worker |
|---|---|---|
| Task của stage quét `silver.events` | 1 task, 117,7M dòng | 2 task, mỗi task 58,9M dòng (lệch 0,2 %) |
| CPU của stage quét / stage gom | 1,83 / 1,27 phút | 1,79 / 1,21 phút |
| Thời gian "Scheduled" của stage quét | 4,31 phút | 8,68 phút |
| Bộ nhớ đỉnh mỗi task của stage gom | 3,44 GB | 1,73 GB |

**Nhận xét:**
- **Truy vấn có chạy phân tán thật.** Công việc chia đều cho 2 worker trên 2 node, mỗi worker giữ một nửa trạng thái gom nhóm, nên bộ nhớ đỉnh mỗi node giảm một nửa.
- **Nhưng không nhanh hơn.** Tổng CPU gần như không đổi (khoảng 3 phút CPU cho A2). Pod Trino đơn không bị giới hạn CPU, nên trung bình đã dùng khoảng 9 core (3 phút CPU trong khoảng 20 s) trên 12 vCPU của WSL. Hai worker chạy trên cùng 12 vCPU đó, không có thêm CPU nào. Thời gian "Scheduled" tăng gấp đôi, nghĩa là các luồng phải chờ CPU nhiều hơn. Ngoài ra dữ liệu còn phải trao đổi qua mạng giữa các pod.
- **Kết luận:** trên một máy vật lý, thêm worker Trino chỉ giúp chia bộ nhớ, không tăng tốc. Trên cụm nhiều máy thật, mỗi worker mang thêm CPU và RAM của máy đó. Lúc ấy cấu hình 2 worker sẽ vừa nhanh hơn, vừa chạy được truy vấn cần nhiều bộ nhớ hơn một máy.
- Sau khi đo, Trino được trả về 1 pod (`run_trino_workers.sh restore`).

**Lệnh** (Spark không chạy; khoảng 15 phút):
```bash
bash experiments/run_trino_workers.sh single
bash experiments/run_trino_workers.sh workers
bash experiments/run_trino_workers.sh restore
```

## E7 — Compaction: file nhỏ từ các lần ghi theo giờ (stretch goal, đo 13/12/2026)

**Câu hỏi:** ghi dữ liệu theo từng lô nhỏ (kiểu nạp tăng dần mỗi giờ) sinh ra bao nhiêu file nhỏ, ảnh hưởng truy vấn thế nào, và các thủ tục bảo trì của Iceberg (`rewrite_data_files`, `expire_snapshots`) lấy lại được bao nhiêu.

**Dữ liệu và bảng:** cùng tuần với E3 (`silver.events` 2025-03-03 → 09, 39.099.563 event), bảng `lake.exp.e7_events` có cùng partition spec và thuộc tính với L1 của E3 (`days(created_at)`, zstd, file mục tiêu 256 MB). Chỉ khác cách ghi: tạo bảng rỗng rồi **append 168 lần, mỗi giờ một lần, mỗi lần một file** (`jobs/experiments/e7_compaction.py --mode build`). Sau đó chạy lần lượt 3 bước bảo trì, mỗi bước là một Spark application riêng (4 executor, image `gh-spark:0.9`):

| Bước | Thủ tục | Spark |
|---|---|---|
| binpack | `CALL lake.system.rewrite_data_files(table => 'exp.e7_events', options => map('target-file-size-bytes','268435456'))` | 38,0 s |
| sort | như trên, thêm `strategy => 'sort', sort_order => 'repo_id'`, `rewrite-all` | 48,5 s |
| expire | `CALL lake.system.expire_snapshots(table => 'exp.e7_events', older_than => <bây giờ>, retain_last => 1)` | 23,0 s |

Bước build (168 commit) mất 471,2 s. Sau mỗi bước, Trino đo đúng 4 truy vấn của E3, mỗi truy vấn 3 lần (Trino khởi động lại trước mỗi bước vì Spark và Trino không chạy cùng lúc, nên lần 1 luôn chạy khi cache còn trống; bảng dùng trung vị), cộng `EXPLAIN ANALYZE` một lần.

**Lệnh chạy lại** (khoảng 20 phút; tắt Superset trước khi đo):
```bash
docker build -f infra/spark.Dockerfile -t localhost:5000/gh-spark:0.9 . && docker push localhost:5000/gh-spark:0.9
kubectl -n serving scale deploy/superset --replicas=0
bash experiments/run_e7.sh   # e7.csv, e7_state.txt, e7_storage.csv, e7_scan.csv, e7_explain/, e7_<mode>_driver.txt
kubectl -n serving scale deploy/superset --replicas=1
python experiments/plot_results.py   # e7_latency.svg, e7_storage.svg
```

### Trạng thái bảng sau từng bước (`e7_state.txt`, `e7_storage.csv`)

| Bước | File dữ liệu | Trung bình / file | Dung lượng dữ liệu hiện tại | Snapshot | Manifest | Bảng thực chiếm trong MinIO (object) |
|---|---|---|---|---|---|---|
| 168 lần ghi theo giờ | **168** | 5,41 MB | 909,1 MB | 169 | 69 | 929,9 MB (674) |
| sau binpack | **7** | 119,72 MB | 838,0 MB | 170 | 70 | **1.768,7 MB** (753) |
| sau sort `repo_id` | 7 | 98,08 MB | **686,6 MB** | 171 | 2 | **2.455,5 MB** (764) |
| sau expire | 7 | 98,08 MB | 686,6 MB | **1** | 2 | **705,4 MB** (182) |

Số dòng ở mọi bước đều là 39.099.563, bằng E3. "Dung lượng dữ liệu hiện tại" là tổng các file mà snapshot hiện tại tham chiếu; cột MinIO là toàn bộ thư mục bảng (`mc du`), gồm cả file của các snapshot cũ và metadata.

### Trino thực đọc bao nhiêu (`e7_scan.csv`, từ EXPLAIN ANALYZE)

| Truy vấn | Bước | Split | Physical input |
|---|---|---|---|
| `one_day` | 168 file / binpack / sort | **24** / 1 / 1 | 13,53 / 10,13 / 7,40 MB |
| `one_repo` | 168 file / binpack / sort | **168** / 7 / 7 | 117,89 / 49,60 / 29,48 MB |
| `one_type` | 168 file / binpack / sort | 168 / 7 / 7 | 88,83 / 49,61 / 29,48 MB |
| `full_agg` | 168 file / binpack / sort | 168 / 7 / 7 | 16,19 / 8,62 / 7,97 MB |

Sau expire, số liệu đọc giống hệt sau sort (expire không đổi snapshot hiện tại).

### Latency (`e7.csv`, trung vị 3 lần, giây)

| Truy vấn | 168 file | binpack | sort | expire |
|---|---|---|---|---|
| one_day | 0,993 | 0,919 | 0,720 | 0,746 |
| one_repo | 0,942 | **0,276** | 0,228 | 0,233 |
| one_type | 0,747 | **0,297** | 0,256 | 0,267 |
| full_agg | 0,542 | **0,175** | 0,195 | 0,199 |

Latency ở đây không so trực tiếp với E3 được: ở E3 Trino đã chạy sẵn, ở E7 Trino vừa khởi động lại trước mỗi bước.

**Nhận xét:**
- **Ghi theo lô nhỏ sinh file nhỏ.** 168 lần ghi theo giờ cho 168 file trung bình 5,4 MB, thay vì 7 file khoảng 100 MB như khi ghi cả tuần một lần (L1 của E3). File nhỏ nén kém hơn: 909 MB so với 698 MB của L1 (+30 %).
- **Truy vấn trả giá theo số file, không theo số dòng.** Cùng 39,1M dòng, nhưng truy vấn không lọc theo ngày phải mở 168 split thay vì 7, và đọc nhiều byte hơn (`one_repo` 117,9 MB so với 49,6 MB: file nhỏ nén kém hơn, và mỗi file có footer, dictionary, thống kê riêng). Sau binpack, ba truy vấn đó nhanh hơn 2,5–3,4 lần (0,94 → 0,28 s; 0,75 → 0,30 s; 0,54 → 0,18 s). `one_day` vốn chỉ mở 24 file của một ngày nên lợi ít (0,99 → 0,92 s).
- **Sort theo `repo_id` giảm dung lượng thêm 18 %** (838 → 687 MB, ngang L1) vì giá trị giống nhau nằm cạnh nhau nén tốt hơn, và byte đọc giảm thêm (49,6 → 29,5 MB). Nhưng **không cắt thêm dòng** cho `one_repo` (vẫn đọc 39,1M dòng): mỗi ngày chỉ còn 1 file, mỗi file chỉ 1 row group (kiểm tra bằng `split_offsets` của bảng `$files`), nên min/max của row group phủ gần như mọi `repo_id`. Ngược lại, `silver.events` có nhiều file mỗi ngày (ngày 05/03 có 5 file) nên sắp theo `repo_id` cắt được dòng (E3: đọc 9,45M dòng). Muốn sort giúp pruning thì cần nhiều row group hoặc nhiều file hơn mỗi partition.
- **Compaction không giải phóng dung lượng; expire mới giải phóng.** Iceberg không xoá file cũ khi rewrite, vì các snapshot cũ vẫn trỏ tới chúng (time travel). Sau binpack và sort, bảng chiếm 1,77 GB rồi 2,46 GB trong MinIO, gấp 3,6 lần phần dữ liệu mà snapshot hiện tại dùng (687 MB). `expire_snapshots` xoá 175 file dữ liệu, 238 manifest và 170 manifest list, đưa bảng về 705 MB và 182 object (từ 764). Đánh đổi: sau expire không còn time travel về các snapshot cũ.
- **Áp dụng cho project:** pipeline chính ghi đè theo ngày nên mỗi ngày chỉ vài file và không cần compaction thường xuyên. Nếu chuyển sang nạp tăng dần theo giờ thì nên chạy `rewrite_data_files` cho các ngày đã đủ dữ liệu (ví dụ mỗi đêm cho ngày hôm qua), rồi `expire_snapshots` theo thời hạn giữ lịch sử (ví dụ 7 ngày).

## E8 — Iceberg schema evolution (stretch goal, đo 14/12/2026)

**Câu hỏi:** schema của GitHub Events thay đổi theo thời gian (ví dụ từ 07/10/2025 PushEvent bỏ `size`, `distinct_size`, `commits`). Khi bảng phải đổi schema theo, Iceberg có phải ghi lại dữ liệu cũ không, và dữ liệu cũ còn đọc đúng không?

**Bảng và dữ liệu:** `lake.exp.e8_push_events`, partition `day(created_at)`. Dữ liệu là PushEvent của 4 ngày 2025-03-03 → 06 lấy từ `bronze.gh_events`, payload tách bằng `json_extract_scalar` như silver. Mỗi ngày nạp ở một thời điểm khác nhau, xen giữa các lần đổi schema. Mọi lệnh chạy bằng Trino 476 (cùng JDBC catalog `lake` với Spark). Số dòng ngày 03-03 là 3.549.413, nhiều hơn `silver.push_events` 2 dòng vì bronze chưa dedup.

**Lệnh chạy lại** (khoảng 4 phút, Trino 1 pod đang chạy):
```bash
bash experiments/run_e8.sh   # e8_steps.csv, e8_checks.txt, e8_time_travel.txt, e8_schemas.txt, e8_log.txt
```

### Các bước và trạng thái bảng (`e8_steps.csv`)

| Bước | Lệnh | Thời gian lệnh | Snapshot | File metadata | File dữ liệu | Dữ liệu (MB) | File ngày 03-03 giữ nguyên |
|---|---|---|---|---|---|---|---|
| v1_create | CTAS ngày 03-03, schema v1 | 8.344 ms | 1 | 2 | 3 | 121,3 | có |
| add_column | `ADD COLUMN repository_id bigint` | **38 ms** | 1 | 3 | 3 | 121,3 | có |
| insert_day2 | nạp 03-04, có `repository_id` | 9.510 ms | 2 | 5 | 6 | 259,8 | có |
| widen_type | `ALTER COLUMN size SET DATA TYPE bigint` | **33 ms** | 2 | 6 | 6 | 259,8 | có |
| rename_column | `RENAME COLUMN head TO head_sha` | **33 ms** | 2 | 7 | 6 | 259,8 | có |
| insert_day3 | nạp 03-05 từ payload đã bỏ `size`, `distinct_size` | 19.029 ms | 3 | 9 | 8 | 399,1 | có |
| drop_readd | `DROP COLUMN distinct_size` rồi `ADD COLUMN distinct_size integer` | **34 ms** | 3 | 11 | 8 | 399,1 | có |
| insert_day4 | nạp 03-06 đủ mọi field | 9.386 ms | 4 | 13 | 11 | 540,1 | có |

"Thời gian lệnh" là thời gian Trino ghi nhận (`system.runtime.queries`); với `drop_readd` là của lệnh `ADD COLUMN` sau. "File ngày 03-03 giữ nguyên": danh sách đường dẫn và kích thước file của partition ngày 03-03 trong `$files` so với ngay sau v1_create.

### Dữ liệu từng ngày dưới schema hiện tại (`e8_checks.txt`, sau bước cuối)

| Ngày | Dòng | `head_sha` có giá trị | `size` có giá trị | Tổng `size` | `distinct_size` có giá trị | `repository_id` có giá trị |
|---|---|---|---|---|---|---|
| 03-03 (schema v1) | 3.549.413 | 3.549.413 | 3.549.413 | 12.794.108 | 0 | 0 |
| 03-04 | 3.648.598 | 3.648.598 | 3.648.598 | 14.428.152 | 0 | 3.648.598 |
| 03-05 (payload kiểu sau 10/2025) | 3.748.421 | 3.748.421 | **0** | NULL | 0 | 3.748.421 |
| 03-06 | 3.742.098 | 3.742.098 | 3.742.098 | 17.841.835 | 3.742.098 | 3.742.098 |

`e8_checks.txt` có bảng này sau từng bước. Trước `drop_readd`, cột `distinct_size` của 03-03 và 03-04 vẫn đủ 3.549.413 và 3.648.598 giá trị.

### Schema Iceberg lưu (`e8_schemas.txt`, đọc từ metadata.json hiện tại)

Iceberg giữ cả 6 phiên bản schema (id 0 → 5). Mỗi cột có một field id cố định: `head` và `head_sha` cùng id 7, `size` id 8 đổi kiểu `int` → `long`, `repository_id` id 10, `distinct_size` cũ id 9, `distinct_size` thêm lại id **11**.

### Time travel (`e8_time_travel.txt`)

`SELECT * FROM lake.exp.e8_push_events FOR VERSION AS OF <snapshot đầu>` trả về đúng schema v1 (cột `head`, `size`, `distinct_size`, không có `repository_id`) và chỉ ngày 03-03 (3.549.413 dòng). Cùng dòng đó đọc ở snapshot hiện tại có `head_sha`, `repository_id` = NULL, `distinct_size` = NULL.

**Nhận xét:**
- **Đổi schema chỉ là thao tác metadata.** Mỗi lệnh `ADD`/`RENAME`/`ALTER TYPE`/`DROP` mất 33–38 ms, chỉ ghi thêm một file metadata.json, không tạo snapshot, không ghi lại file dữ liệu nào: 3 file của ngày 03-03 giữ nguyên đường dẫn và kích thước qua mọi bước. Tạo hay nạp một ngày (khoảng 3,6M dòng, 120–140 MB) mất 8–19 s. Với bảng 117,7M dòng của project, nếu đổi schema bằng cách ghi lại dữ liệu thì phải chạy lại pipeline (backfill 21 ngày bronze → silver → typed mất 69 phút, `docs/data/backfill_2025-03-03_2025-03-23.log`).
- **Dữ liệu cũ đọc đúng dưới schema mới.** Cột thêm mới trả NULL cho file cũ. Cột nới kiểu `int` → `bigint` đọc được cả file cũ, tổng `size` không đổi. Cột đổi tên vẫn đọc đủ giá trị ở file cũ, vì Iceberg tìm cột trong file Parquet theo field id chứ không theo tên.
- **Mô phỏng thay đổi tháng 10/2025:** ngày 03-05 nạp từ payload đã bị bỏ `size`, `distinct_size`. Job không lỗi, hai cột đó NULL 100 % cho đúng ngày đó, các ngày khác không bị ảnh hưởng. Đây là lý do `docs/event-schema.md` mục 5 yêu cầu đo tỷ lệ null theo tháng: lỗi kiểu này không làm job dừng.
- **Xoá rồi thêm lại cùng tên không lấy lại dữ liệu cũ.** `distinct_size` thêm lại nhận field id mới (11), nên các file cũ (vẫn chứa cột id 9) bị đọc là NULL. Muốn có lại thì phải nạp lại dữ liệu. Vì vậy khi nguồn tạm thời bỏ một field, nên giữ cột (để NULL) thay vì xoá.
- **Time travel dùng schema của snapshot đó**, không phải schema hiện tại, nên truy vấn cũ viết theo tên cột cũ vẫn chạy được trên snapshot cũ.
- **Partition evolution đã thử nhưng bỏ khỏi E8.** Lệnh `SET PROPERTIES partitioning = ARRAY['day(created_at)', 'bucket(repo_id, 8)']` trên bảng này, ở cả 2 lần chạy, tạo partition spec mới chỉ còn `bucket(repo_id, 8)` (mất trường theo ngày), trong khi cùng chuỗi lệnh trên bảng 10 dòng giữ đủ 2 trường. Chưa tìm ra nguyên nhân, nên E8 chỉ giữ phần schema. Bằng chứng: `e8_partition_attempt.txt`.
