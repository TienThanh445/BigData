# Tổng quan project cho cả nhóm

File này dành cho người **chưa theo dõi quá trình làm**: đọc xong sẽ biết đề yêu cầu gì, hệ thống đã dựng ra sao, kết quả chính là gì, chỗ nào khác với đề và vì sao, và cần lưu ý gì khi chạy lại, viết báo cáo hay trả lời câu hỏi lúc bảo vệ.

Thứ tự đọc gợi ý:
1. File này (khoảng 20 phút).
2. `docs/architecture.md` mục 0: sơ đồ hệ thống và lý do chọn công nghệ.
3. `docs/analytics.md` và `docs/experiments.md`: kết quả phân tích và thí nghiệm, có diễn giải.
4. Khi cần chi tiết: `docs/event-schema.md`, `docs/transformation-spec.md`, `docs/data-quality.md`.
5. Khi cần chạy lại: `README.md` (cài đặt từ đầu, 11 bước).

Mọi con số trong file này lấy từ các file trong `docs/` hoặc `experiments/results/`; nguồn ghi ngay cạnh.

---

## 1. Đề bài yêu cầu gì

Môn Big Data Storage and Processing (SoICT – HUST), Project 3: *Mining the Global Open-Source Software Ecosystem*.

**Câu hỏi nghiệp vụ:** dựng một nền tảng dữ liệu có khả năng mở rộng để mô tả sự tiến hoá của hệ sinh thái mã nguồn mở và phát hiện repo hoặc cộng đồng có hoạt động thay đổi nhanh.

**Dữ liệu:** file GH Archive thô `https://data.gharchive.org/YYYY-MM-DD-H.json.gz`, mỗi file là mọi event công khai của GitHub trong 1 giờ. Đề khuyến nghị 6–24 tháng, tốt nhất 30–80 GB. **Phải tự tải và tự xử lý file thô**; chỉ truy vấn bản có sẵn (BigQuery) là không đạt.

**Yêu cầu chung cho mọi project:**
- Một hệ thống phân tán chạy được trọn luồng: nguồn → ingestion → object storage → table layer → xử lý phân tán → SQL serving → dashboard. Không chỉ là notebook hay vài script.
- Triển khai trên **Kubernetes hoặc cloud**. Docker Compose trên một máy là không đạt.
- Có ingestion tái lập được, phân tích có ý nghĩa, dashboard, thí nghiệm mở rộng có số đo, và ít nhất một thí nghiệm gây lỗi rồi phục hồi.
- Phải giải thích được các quyết định kiến trúc, không chỉ ghép công nghệ.

**Yêu cầu tối thiểu của Project 3:**
1. Downloader tự động, giữ nguyên file nén gốc theo giờ.
2. Parse JSON lồng nhau, nhiều loại event; có tài liệu event schema dùng được.
3. Chuyển sang bảng Parquet/Iceberg, có chiến lược cho trường chung và trường riêng theo loại event.
4. Tổng hợp phân tán và SQL serving trên hàng chục triệu event.
5. Dashboard, so sánh định dạng lưu trữ, thử scale-out và thử phục hồi lỗi.

**Phân tích bắt buộc:** khối lượng event theo loại và số repo hoạt động theo thời gian; số contributor khác nhau; mẫu Push/Issue/PR/Fork; quỹ đạo tăng trưởng repo; mức tập trung contributor; quan hệ issue ↔ PR; phân bố theo thời gian; repo tăng hoạt động bất thường; **một metric cộng đồng do nhóm tự định nghĩa**. Ít nhất 5 truy vấn phải quét dữ liệu lớn, không chỉ đọc bảng tổng hợp nhỏ.

**Thí nghiệm bắt buộc:**
- JSON thô so với Parquet/Iceberg: dung lượng, throughput quét, latency truy vấn.
- Quy mô dữ liệu 10M → 50M → 100M+ event (nếu hạ tầng cho phép).
- So sánh ít nhất 2 cách partition: lợi ích pruning và rủi ro file nhỏ, lệch kích thước.
- Chạy một phép tổng hợp nặng trên nhiều worker, rồi chạy lại khi có một worker bị tắt.
- Phân tích ít nhất một execution plan của Spark, chỉ ra shuffle, skew hoặc chi phí chính.

**Sản phẩm phải nộp:** Git repo; cấu hình triển khai; sơ đồ kiến trúc; báo cáo dataset và chất lượng dữ liệu; hướng dẫn cài đặt tái lập được; demo end-to-end; dashboard; log và kết quả thí nghiệm; báo cáo kỹ thuật; thuyết trình 15–20 phút. Riêng Project 3 thêm: tài liệu event schema, đặc tả biến đổi raw → curated, kết quả JSON so với columnar, phân tích execution plan của ít nhất một truy vấn nặng.

**Trọng số chấm:** kiến trúc 15 %, xử lý dữ liệu bán cấu trúc 15 %, thiết kế lưu trữ và schema 15 %, phân tích phân tán 15 %, thí nghiệm định dạng lưu trữ 15 %, mở rộng và chịu lỗi 15 %, dashboard 5 %, báo cáo + tái lập + thuyết trình 5 %.

---

## 2. Hệ thống đã dựng

```
data.gharchive.org (file giờ .json.gz)
        │  Kubernetes Job chạy ingestion/downloader.py
        ▼
MinIO: bucket gharchive-raw (file gốc, bật versioning, không bao giờ sửa/xoá)
        │  Spark (Spark Operator) đọc JSON thô
        ▼
Iceberg (catalog JDBC trên Postgres, tên catalog "lake"), dữ liệu nằm trong bucket lakehouse:
   bronze.gh_events      tách các cột chung, payload giữ nguyên dạng chuỗi JSON
   silver.events         khử trùng, thêm cột is_bot, event_date, ...
   silver.<loại>_events  6 bảng, mỗi bảng parse payload của một loại event
   gold.*                bảng tổng hợp cho dashboard
        │
        ▼
Trino (SQL) ──► Superset (2 dashboard)
```

Tất cả chạy trên **một cụm Kubernetes k3d gồm 1 server + 3 agent**, dựng trong WSL2 Ubuntu trên laptop Windows 11 của A (WSL được cấp 12 CPU, 20 GB RAM).

| Thành phần | Phiên bản | Vai trò |
|---|---|---|
| k3d / k3s | v5.8.3 / v1.31.5 | Kubernetes nhiều node chạy trong container Docker |
| MinIO | 2025.7.23 | Object storage tương thích S3: raw, file Iceberg, event log của Spark |
| Postgres | 16.4 | Lưu catalog Iceberg (thay Hive Metastore) và metadata của Superset |
| Spark + Iceberg | 3.5.3 + 1.6.1, Spark Operator 2.1.1 | Mọi job xử lý; mỗi job là một `SparkApplication` |
| Spark History Server | | Xem lại Spark UI của mọi job đã chạy |
| Trino | 476, 1 pod | SQL trên bảng Iceberg cho phân tích và dashboard |
| Superset | 4.1.2 | Dashboard |

Namespace: `storage` (MinIO, Postgres), `processing` (Spark Operator, History Server, các job Spark), `serving` (Trino, Superset), `orchestration` (Job tải dữ liệu).

### Thuật ngữ cần biết

| Thuật ngữ | Nghĩa trong project |
|---|---|
| Event | Một dòng JSON trong file GH Archive: ai (`actor`) làm gì (`type`) trên repo nào (`repo`) lúc nào (`created_at`), cộng phần `payload` khác nhau theo loại |
| Phong bì (envelope) | Các field chung mọi event đều có: id, type, created_at, actor, repo, org, public |
| Raw / bronze / silver / gold | Các tầng dữ liệu, từ thô đến đã tổng hợp (mô hình "medallion") |
| Iceberg | Định dạng bảng trên file Parquet: có snapshot, ghi nguyên tử, ghi đè từng partition, lọc file bằng metadata |
| Partition pruning | Bỏ qua các partition (thư mục/file) không chứa dữ liệu cần, nhờ điều kiện lọc |
| Executor | Tiến trình làm việc của Spark, ở đây mỗi executor là một pod 1 core. "Worker" trong đề tương ứng với executor |
| Shuffle | Bước Spark chia lại dữ liệu giữa các executor theo khoá (khi GROUP BY, JOIN, window) |
| AQE | Adaptive Query Execution: Spark tự gộp partition, đổi kiểu join khi đang chạy |
| Bot | Tài khoản có login kết thúc bằng `[bot]` |

---

## 3. Bản đồ repo

| Đường dẫn | Có gì |
|---|---|
| `README.md` | Cài đặt từ đầu (11 bước, mỗi bước có lệnh kiểm tra), khởi động lại sau khi tắt máy, History Server, Superset |
| `infra/` | Manifest và Helm values của MinIO, Postgres, Spark Operator, Trino, Superset, History Server; `spark.Dockerfile`; template job Spark |
| `ingestion/` | `downloader.py`, Dockerfile, các Kubernetes Job tải dữ liệu |
| `jobs/bronze`, `jobs/silver`, `jobs/gold` | Code PySpark của từng tầng |
| `jobs/analytics/` | 12 file SQL của A1–A9 (chạy trên Trino); kết quả và `EXPLAIN` trong `results/` |
| `jobs/experiments/` | Code Spark dùng cho E1, E3 và truy vấn chung của E2/E4/E5/E6 |
| `experiments/` | `run_eN.sh` để chạy từng thí nghiệm; `results/` (CSV, log, plan); `figures/` (biểu đồ); `README.md` (điều kiện đo chuẩn) |
| `dashboards/` | File export Superset, script dựng và kiểm tra dashboard |
| `scripts/` | Backfill, submit job, kiểm tra dữ liệu (`check_*.sql`, `data_quality.sql`, `schema_profile.sql`) |
| `docs/` | Tài liệu (bảng dưới); `docs/data/` là các file kết quả đo, kiểm tra dùng làm bằng chứng |

| Tài liệu | Trả lời câu hỏi |
|---|---|
| `docs/architecture.md` | Hệ thống gồm gì, vì sao chọn vậy, vì sao chọn khoảng dữ liệu này |
| `docs/event-schema.md` | JSON của GH Archive có những field gì, tỷ lệ null, field nào được giữ |
| `docs/transformation-spec.md` | Từng cột đi từ raw qua bronze, silver tới gold như thế nào |
| `docs/data-quality.md` | Dữ liệu có đủ, có trùng, có lỗi không; xử lý ra sao |
| `docs/analytics.md` | Kết quả A1–A9 và diễn giải |
| `docs/experiments.md` | Kết quả E1–E6 và diễn giải |

---

## 4. Đối chiếu yêu cầu đề với những gì đã làm

| Yêu cầu | Đáp ứng bằng | Trạng thái |
|---|---|---|
| Kubernetes / cloud | Cụm k3d 4 node, mọi thành phần là pod | Xong |
| Downloader tự động, giữ file gốc | `ingestion/downloader.py` chạy bằng Kubernetes Job; bucket `gharchive-raw` có versioning; manifest ghi sha256 và số dòng từng file | Xong: 504/504 file |
| Parse JSON + tài liệu schema | `jobs/bronze/load_day.py`, `jobs/silver/typed.py` (schema tường minh cho từng loại, không suy schema); `docs/event-schema.md` | Xong |
| Parquet/Iceberg, trường chung + trường riêng | `silver.events` (cột chung) + 6 bảng typed (cột riêng); `docs/transformation-spec.md` mục 6 | Xong |
| Tổng hợp phân tán + SQL serving trên hàng chục triệu event | Spark và Trino trên 117,7M event | Xong |
| Đủ phân tích bắt buộc + 1 metric tự định nghĩa | A1–A9, metric IRR72 (`docs/analytics.md`) | Xong |
| ≥ 5 truy vấn quét dữ liệu lớn | 6 truy vấn quét toàn bộ `silver.events`: A1, A2, A3, A5, A5b, A7 | Xong |
| Dashboard | Superset 2 trang, 15 biểu đồ, mỗi biểu đồ 0,1–0,5 s (`dashboards/check_dashboards.txt`) | Xong |
| JSON vs Parquet/Iceberg | E1 | Xong |
| Quy mô 10M → 50M → 100M+ | E2: 11,7M / 51,0M / 117,7M | Xong |
| ≥ 2 cách partition | E3: 3 cách | Xong |
| Scale-out + tắt 1 worker | E4 (1, 2, 4 executor), E5 (kill executor, 3 cấu hình) | Xong |
| Execution plan | E6, thêm bài học về plan ở E1 | Xong |
| Báo cáo chất lượng dữ liệu | `docs/data-quality.md` | Xong |
| Hướng dẫn cài đặt | `README.md` | Đã viết; **chưa có người thứ hai dựng thử** |
| Sơ đồ kiến trúc | `docs/architecture.md` mục 0 (dạng chữ) | Cần bản hình cho báo cáo, slide |
| Demo end-to-end | | **Chưa có kịch bản** |
| Báo cáo kỹ thuật, slide 15–20 phút | | **Chưa làm** |
| Ảnh chụp làm bằng chứng | | **Chưa chụp** |

Stretch goal (không bắt buộc): đã có so sánh `count(DISTINCT)` chính xác với `approx_distinct` (A2) và phân tích skew (E6). Chưa làm: compaction file nhỏ, schema evolution của Iceberg, replay tăng dần, đồ thị contributor–repo.

---

## 5. Những chỗ khác với đề, và lý do

Đây là các điểm **phải nói rõ trong báo cáo và khi bảo vệ**. Không điểm nào vi phạm yêu cầu bắt buộc, nhưng đều là chỗ dễ bị hỏi.

### 5.1. Dữ liệu chỉ 3 tuần, không phải 6–24 tháng

- Dùng **21 ngày 2025-03-03 (thứ Hai) → 2025-03-23 (Chủ nhật)**: 504 file, 50,42 GiB nén, 117.726.695 event. Dung lượng nằm trong khoảng 30–80 GB đề khuyến nghị, chỉ độ dài thời gian là ngắn hơn.
- Lý do 1: **từ 07/10/2025 GitHub bỏ bớt dữ liệu** trong Events API: PushEvent mất `commits`, `size`, `distinct_size`; các event issue, PR, comment mất `author_association`. File giờ cũng nhỏ đi còn khoảng 1/3, rồi ít hơn nữa; một giờ tháng 11/2026 chỉ có 4.500 event và không còn PushEvent (`docs/architecture.md` mục 2). Muốn dữ liệu đủ field thì phải lấy trước 10/2025.
- Lý do 2: 6 tháng dữ liệu đủ field khoảng 500 GB nén, vượt đĩa và RAM của một laptop. Mạng nhà chỉ tải được 3–6 MB/s (`docs/data/download_throughput.txt`), 21 ngày đã mất vài giờ.
- 3 tuần trọn vẹn (thứ Hai → Chủ nhật) để so sánh được theo thứ trong tuần.
- Vì cả khoảng nằm trước mốc 10/2025, không có tình trạng schema lẫn lộn (`docs/data-quality.md` mục 8).
- Hệ quả cho phân tích: "tiến hoá của hệ sinh thái" chỉ nhìn được ở thang ngày và tuần, không thấy xu hướng theo tháng hoặc năm. A8 (repo tăng bất thường) dùng baseline 7 ngày thay cho 8 tuần, và 7 ngày đầu chỉ dùng làm baseline.

### 5.2. Kubernetes chạy trên một máy vật lý

- 3 máy của nhóm không chung mạng LAN, nhóm không có credit cloud hay máy lab. Vì vậy cụm là **k3d nhiều node trên laptop của A**. Đây vẫn là Kubernetes thật (4 node, Spark Operator, Service, PVC, pod bị kill thì Kubernetes tạo lại), nên đáp ứng yêu cầu "Kubernetes hoặc cloud", và không phải Docker Compose.
- Nhưng 4 node dùng chung CPU, RAM và đĩa của một máy. Hệ quả: E4 (scale-out) có speedup thấp hơn lý tưởng, vì các executor tranh nhau băng thông bộ nhớ, đĩa và một pod MinIO. `docs/experiments.md` mục E4 đã phân tích điều này.
- Mọi lần chạy trên toàn bộ dữ liệu và mọi số đo đều làm trên máy A, để cùng điều kiện.

### 5.3. "Worker" trong thí nghiệm là executor 1 core

- Đề nói 1 → 2 → 4 worker. Ở đây là 1 → 2 → 4 **executor Spark**, mỗi executor là một pod 1 core, heap 2 GB + overhead 1 GB.
- "Tắt một worker" (E5) là `kubectl delete pod <executor> --grace-period=0 --force` khi job đang chạy, giống pod hoặc node bị sập đột ngột.

### 5.4. Các lựa chọn gọn hơn kiến trúc tham khảo

| Kiến trúc tham khảo / thường gặp | Project dùng | Lý do |
|---|---|---|
| Hive Metastore | Iceberg JDBC catalog trên Postgres | Bớt một dịch vụ; Spark và Trino đọc chung catalog `lake` |
| Airflow | Kubernetes Job + `scripts/backfill.sh` | Luồng chỉ có 4 bước tuần tự theo ngày, mỗi bước chạy lại an toàn; Airflow nặng mà không thêm gì |
| Trino nhiều worker | Trino 1 pod (coordinator kiêm worker) | RAM không đủ; Trino và Spark không chạy cùng lúc, các script tự scale Trino về 0 khi chạy Spark |
| Prometheus/Grafana | Spark History Server, `kubectl top`, bảng `lake.ops.job_runs` | Đủ cho thí nghiệm, đỡ tốn RAM |
| Image `minio/minio`, Bitnami | `bitnamilegacy/minio`, `postgres:16.4`, manifest tự viết | Image chính thức không còn trên Docker Hub (kiểm tra 30/11/2026) |

### 5.5. Chỉ 6/15 loại event có bảng riêng

- Có 15 loại event. 6 loại được parse payload thành bảng riêng: Push, PullRequest, Issues, IssueComment, Fork, Watch. Chúng chiếm 81,7 % số event và đủ cho mọi phân tích bắt buộc.
- 9 loại còn lại vẫn có đủ cột chung trong `silver.events`, còn payload giữ nguyên ở bronze. Muốn thêm bảng thì chỉ cần thêm schema, không phải tải lại (`docs/event-schema.md` mục 4).

### 5.6. Bot được tách riêng

- 24,04 % số event do bot (login kết thúc `[bot]`), dù bot chỉ chiếm 0,09 % số actor.
- Metric về **người** (contributor, A5, A8, A9) bỏ bot. Metric về **khối lượng** (A1, A7, trang Tổng quan) vẫn đếm cả bot, và dashboard hiển thị riêng tỷ lệ bot.
- Có tài khoản tự động không mang hậu tố `[bot]` (ví dụ `RayhanZuck`: khoảng 170 nghìn event mỗi ngày, chỉ trên 8 repo) nên vẫn bị tính là người. Đây là hạn chế đã ghi trong `docs/data-quality.md` mục 5.

### 5.7. Cách đo thí nghiệm

- E1 (JSON thô) đo bằng **Spark**: hệ thống không có Hive Metastore, nên Trino không có catalog để khai báo bảng trên file JSON thô, còn Spark đọc thẳng file `.json.gz` trong MinIO. E3 (partition) đo bằng **Trino**, vì `EXPLAIN ANALYZE` của Trino cho thấy rõ số file và byte thực đọc.
- E1 và E3 chạy trên tập con (2 ngày và 1 tuần) để mỗi cấu hình đo được 3 lần trong thời gian hợp lý. E2 mới chạy trên toàn bộ dữ liệu.
- Mỗi cấu hình chạy 3 lần, báo cáo dùng **trung vị**; lần 1 luôn chậm hơn vì JVM còn lạnh.

---

## 6. Kết quả chính (để nắm nhanh)

### Dữ liệu và pipeline

| Chỉ số | Giá trị | Nguồn |
|---|---|---|
| File raw | 504/504, 50,42 GiB nén, 0 file hỏng | `docs/data/ingest_2025-03-03_2025-03-23.txt` |
| Bronze | 117.726.695 dòng, 0 dòng vào quarantine | `docs/data/backfill_check_2025-03.txt` |
| Silver | 117.726.613 dòng (bỏ 82 dòng trùng) | như trên |
| Loại event lớn nhất | PushEvent 64,79 % | `docs/event-schema.md` mục 2 |
| Thời gian backfill 21 ngày | 69 phút (bronze 34, silver 7, typed 28), 4 executor | `docs/data/backfill_2025-03-03_2025-03-23.log` |
| Gold | 197 s | `docs/data/gold_build.txt` |
| Dung lượng | bronze 36,92 GB; `silver.events` 2,23 GB (bỏ payload còn khoảng 6 %) | `docs/transformation-spec.md` mục 6 |

### Chất lượng dữ liệu (`docs/data-quality.md`)

- Dữ liệu đủ và nguyên vẹn: không thiếu giờ nào, không dòng JSON hỏng, mọi event nằm đúng giờ của file chứa nó.
- 82 dòng trùng `event_id` (78 id), đều là cùng một dòng JSON lặp lại trong cùng file giờ; đã khử ở silver, bronze giữ nguyên để khớp với raw.
- 1,36 % repo đổi tên trong kỳ (một repo có 143 tên), nên mọi phép gom theo repo dùng `repo_id`, không dùng tên.
- Vài nghìn event PR có trạng thái lệch với hành động (0,28 % PR `opened` mà `state` khác `open`); giữ nguyên, phân tích không dựa vào field này.

### Phân tích (`docs/analytics.md`)

- 6 truy vấn quét toàn bộ 117,7M event, mỗi truy vấn 3–25 s trên Trino 1 pod.
- A8: phần lớn đỉnh tăng bất thường là **đợt tăng sao trong 1 ngày** (ví dụ suitenumerique/docs ngày 16/03, z = 541). microsoft/typescript-go và openai/openai-agents-python cùng nổi lên ngày 11/03, đúng ngày hai dự án được công bố: một cách kiểm chứng bên ngoài.
- **Metric tự định nghĩa A9, IRR72:** tỷ lệ issue (do người mở) được một người khác phản hồi trong 72 giờ. Lý do chọn: người mới thường bắt đầu bằng việc mở issue, không được trả lời thì ít quay lại; với 3 tuần dữ liệu, metric này đo trọn vẹn được, còn retention dài hạn thì không. Trên 5.231 repo đủ điều kiện: trung vị 0,45, gộp chung 0,427. Điều kiện "ít nhất 5 người mở, không ai mở quá 50 %" được thêm sau khi thấy top repo toàn là luồng issue tự động.

### Thí nghiệm (`docs/experiments.md`)

| Thí nghiệm | Kết quả chính |
|---|---|
| E1 JSON vs Parquet vs Iceberg (2 ngày, 11,7M event) | Parquet zstd / Iceberg nhỏ hơn JSON gz 32 %, nhưng Parquet snappy **lớn hơn** 50 % (cột `payload` là chuỗi dài). Truy vấn chỉ cần vài cột nhanh hơn hàng chục lần (đếm theo loại: 39,1 s với JSON, 0,68 s với Iceberg); quét toàn bộ chỉ nhanh hơn khoảng 2,7 lần. Bài học: lọc cột partition DATE bằng chuỗi làm mất pruning, Iceberg đọc cả 21 ngày thay vì 2 |
| E2 quy mô (11,7M / 51,0M / 117,7M) | 4,9 s / 11,0 s / 27,6 s. Từ 50M trở lên thời gian gần tuyến tính, khoảng 4,3–4,7 triệu event/s; ở 11,7M chi phí cố định chiếm phần lớn |
| E3 partition (1 tuần, 3 cách) | Theo ngày: tốt cho lọc theo thời gian. Tháng + bucket(repo): tốt cho lọc 1 repo, file cân bằng nhất. Ngày + loại event: 105 file, nhỏ nhất 82 KB, lệch nhau nhiều, truy vấn không khớp partition phải mở cả 105 file. Project giữ partition theo ngày và sắp dữ liệu theo `repo_id` trong file |
| E4 scale-out (1 → 2 → 4 executor) | 22,0 s → 13,5 s → 9,5 s, speedup 1,63 và 2,32. Thấp hơn lý tưởng vì các executor chung một máy, và sau shuffle chỉ còn 4–5 task |
| E5 kill executor | Kết quả luôn đúng (cùng số dòng và checksum, Iceberg không có snapshot dở). Cấu hình mặc định mất khoảng 93 s so với 9,5 s khi không lỗi: thời gian chủ yếu là **chờ phát hiện** executor chết (tới 46 s) và **chờ timeout kết nối shuffle** (73–124 s), không phải tính lại. Hạ timeout xuống 10 s và poll 5 s thì còn khoảng 21 s |
| E6 execution plan | 3 lần shuffle, không có skew (task lâu nhất ≤ 1,35 lần trung vị) nhờ gom một phần trước shuffle. Thử tối ưu bằng lọc trước thì **chậm hơn** (13,6 s so với 9,1 s) vì Spark quét bảng hai lần; plan cho thấy rõ nguyên nhân |

---

## 7. Những điểm cần lưu ý

### Khi chạy lại hệ thống

- Mọi lệnh `bash` chạy **trong Ubuntu (WSL), ở gốc repo**. Repo ép xuống dòng kiểu LF (`.gitattributes`); nếu sửa script trên Windows mà bị chuyển thành CRLF thì bash sẽ lỗi `$'\r': command not found`.
- **Spark và Trino không chạy cùng lúc** (không đủ RAM). Backfill và các script thí nghiệm tự scale Trino về 0; chạy phân tích hay mở dashboard thì scale lại 1: `kubectl -n serving scale deploy/trino-coordinator --replicas=1`.
- Docker Desktop đôi khi tự tắt, kéo theo cả cụm và các `port-forward`. Sau khi bật lại, làm theo `README.md` mục "Sau khi khởi động lại máy" (gồm cách sửa lỗi `x509` khi node đổi IP).
- Mật khẩu (MinIO, Postgres, Superset) nằm trong file `.env` **không có trong repo**; mỗi máy tự sinh bằng `infra/secrets/make-secrets.sh` từ mẫu `.env.example` (`infra/superset/install.sh` cũng tự gọi script này).
- Muốn thử trên máy khác mà không tải 21 ngày: README bước 7 có Job tải 1 ngày (`ingestion/k8s/download-test-2025-03-12.yaml`, khoảng 10 phút), bước 8 có lệnh chạy riêng một ngày.

### Nguyên tắc dữ liệu

- **Không bao giờ sửa hoặc xoá object trong `gharchive-raw`.** Raw là bất biến; mọi tầng sau dựng lại được từ đây.
- Mọi job chạy lại được an toàn: bronze và silver ghi đè đúng partition ngày đó, gold dựng lại toàn bộ bảng. Chạy lại không làm trùng dữ liệu.
- Bronze partition theo `source_date` (ngày của file raw), không theo `created_at`, để ghi đè ngày này không thể đụng tới ngày bên cạnh.

### Khi viết báo cáo, làm slide

- **Mọi con số phải truy được về một file** trong `experiments/results/` hoặc `docs/`. Không gõ tay số mới, không làm tròn khác với tài liệu.
- Các thí nghiệm dùng trung vị của 3 lần; nói rõ điều này khi đưa số.
- E1/E3 dùng image `gh-spark:0.6`, E2/E4–E6 dùng `gh-spark:0.7` (`docs/experiments.md` đầu file). Trong cùng một thí nghiệm, mọi cấu hình dùng cùng image.
- Những điểm ở mục 5 nên có một mục "Hạn chế và khác biệt so với đề" riêng trong báo cáo.

### Câu hỏi dễ gặp khi bảo vệ

| Câu hỏi | Ý trả lời | Đọc thêm |
|---|---|---|
| Vì sao không lấy 6 tháng? | Dữ liệu sau 10/2025 mất field và ít hẳn; 6 tháng trước đó khoảng 500 GB, vượt hạ tầng | Mục 5.1, `architecture.md` mục 2 |
| Một máy thì có gọi là phân tán không? | Vẫn là Kubernetes nhiều node, job chia task cho nhiều pod, kill pod thì hệ thống tự phục hồi; hạn chế là tài nguyên vật lý dùng chung, đã đo và phân tích ở E4 | Mục 5.2 |
| Vì sao giữ payload dạng chuỗi ở bronze? | Không mất field nào, chạy lại được khi cần thêm bảng mới mà không phải tải lại; silver mới tách cột để truy vấn nhanh | `transformation-spec.md` mục 6 |
| Vì sao Parquet snappy lại lớn hơn JSON gz? | Cột `payload` là chuỗi JSON dài, định dạng cột không giúp được; snappy nén yếu hơn gzip; đổi sang zstd thì nhỏ hơn 32 % | E1 |
| Vì sao speedup 4 executor chỉ 2,32? | Chung một máy (băng thông, một MinIO), sau shuffle chỉ còn 4–5 task, công việc nhỏ nên chi phí cố định chiếm tỷ lệ lớn | E4 |
| Kill executor thì dữ liệu có bị sai không? | Không: Spark chạy lại task và stage bị mất, Iceberg chỉ công bố snapshot khi ghi xong; 9 lần chạy cùng checksum | E5 |
| Metric cộng đồng là gì, vì sao chọn? | IRR72, mục 6 ở trên | `analytics.md` A9 |
| Xử lý bot thế nào? | Tách theo hậu tố `[bot]`; metric về người bỏ bot, metric khối lượng giữ; còn sót tài khoản tự động không có hậu tố | Mục 5.6 |

---

## 8. Việc còn lại

| Việc | Ghi chú |
|---|---|
| Kiểm chứng kết quả phân tích với trang GitHub | Lấy 5–10 repo từ A4, A8, A8b, A9b, mở trang GitHub xem có khớp không (repo có thật, sao tăng hợp lý, có thông báo ra mắt, issue spam); hướng dẫn ở cuối `docs/analytics.md`; ghi kết quả vào `docs/data/analytics-check.md` |
| Chụp ảnh cho báo cáo | Theo `docs/screenshots.md` (63 ảnh, mỗi ảnh có lệnh, kết quả đúng và mục báo cáo). Ảnh chụp trên máy A, lưu `docs/screenshots/` |
| Dựng lại hệ thống theo README trên một máy khác | Đây là bằng chứng "tái lập được"; mọi chỗ vấp ghi vào `docs/repro-notes.md` để sửa README |
| Kịch bản demo | Đi theo từng phần của đề; còn phải chốt cách demo "nạp thêm một ngày mới" mà không làm thay đổi số liệu trong báo cáo (rollback snapshot Iceberg sau demo, hoặc nạp vào bảng riêng) |
| Sơ đồ kiến trúc dạng hình | Cho báo cáo và slide, dựa trên `docs/architecture.md` mục 0 |
| Báo cáo kỹ thuật (Word) | Có mục riêng cho các khác biệt ở mục 5 |
| Slide 15–20 phút | |

Phân công chi tiết theo người: `docs/team/README.md` (bảng phân công) và tài liệu riêng của từng thành viên trong `docs/team/`.
