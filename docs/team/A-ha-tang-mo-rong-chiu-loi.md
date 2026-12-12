# Thành viên A: Hạ tầng, vận hành, mở rộng và chịu lỗi

Bảng phân công chung: [README.md](README.md). Tài liệu này là mọi thứ A cần nắm để trình bày và trả lời câu hỏi về mảng của mình.

## 1. Phạm vi

A trả lời 3 câu hỏi của giảng viên:
1. **Hệ thống chạy ở đâu, gồm những gì, vì sao chọn như vậy?** (tiêu chí Kiến trúc và triển khai, 15 điểm)
2. **Dữ liệu thô vào hệ thống thế nào, và job được chạy, theo dõi, chạy lại ra sao?** (ingestion, tầng raw bất biến, cơ chế chạy job, snapshot Iceberg)
3. **Thêm tài nguyên thì nhanh hơn bao nhiêu, và hỏng một phần thì hệ thống có tự phục hồi không?** (tiêu chí Khả năng mở rộng và chịu lỗi, 15 điểm: E4, E4b, E5, E5b, Trino 2 worker)

Chỗ nối với người khác:
- A giao cho B: file raw trong bucket `gharchive-raw` + manifest, cụm có Spark chạy được, `scripts/submit.sh`.
- A dùng của C: truy vấn `jobs/experiments/scale_query.py` (cùng logic với A8) làm tải cho E4, E5.

## 2. Luồng của mảng A

```
data.gharchive.org ──(Kubernetes Job: ingestion/downloader.py)──► MinIO gharchive-raw (versioning, bất biến)
                                                                 └─► lakehouse/ops/ingest_manifest/*.json
k3d: 1 server + 3 agent (4 node Kubernetes trên WSL2 của máy A)
  namespace storage       MinIO, Postgres (catalog Iceberg `lake`)
  namespace processing    Spark Operator, các SparkApplication, Spark History Server
  namespace serving       Trino 476 (1 pod), Superset 4.1.2
  namespace orchestration Job tải dữ liệu
Chạy job: bash scripts/submit.sh <tên> <số executor> <file.py> [tham số]
  → điền infra/jobs/spark-job.tmpl.yaml → kubectl apply → Spark Operator tạo pod driver + executor
  → mỗi job ghi 1 dòng vào lake.ops.job_runs, event log vào s3a://spark-logs/events (History Server đọc)
```

## 3. Những file A phải hiểu

### 3.1. Cụm và các dịch vụ

| File | Nội dung chính | Điểm cần giải thích được |
|---|---|---|
| `infra/wsl/wslconfig.example` | WSL2 nhận 12 CPU, 20 GB RAM, swap ở ổ D | Toàn bộ cụm dùng chung tài nguyên này; đây là giới hạn chi phối E4, E5b, Trino 2 worker |
| `infra/k3d/cluster.yaml` | Cụm `gh`: 1 server + 3 agent, k3s v1.31.5; registry `gh-registry:5000`; tắt traefik; PVC nằm ở `/srv/k3d-gh/storage` ngoài container node | Vì sao k3d chứ không Docker Compose: đề cấm Compose một máy; k3d cho Kubernetes thật (node, Service, PVC, scheduler, Operator). Dữ liệu PVC còn nguyên khi xoá và tạo lại cụm |
| `infra/k3d/namespaces.yaml` | 4 namespace: storage, processing, serving, orchestration | Tách theo tầng của kiến trúc |
| `infra/k3d/storageclass-retain.yaml` | StorageClass `local-path-retain` | Xoá PVC không xoá dữ liệu |
| `infra/minio/minio.yaml`, `init-buckets-job.yaml` | MinIO standalone (`bitnamilegacy/minio`), PVC 150 Gi; Job tạo 3 bucket và bật versioning cho `gharchive-raw` | Image chính thức không còn trên Docker Hub (kiểm tra 30/11/2026). Versioning = lớp bảo vệ thứ hai cho raw bất biến |
| `infra/postgres/postgres.yaml` | Postgres 16.4: database `iceberg` (catalog) và `superset` | Vì sao JDBC catalog thay cho Hive Metastore: bớt một dịch vụ; Spark và Trino cùng đọc catalog `lake` |
| `infra/secrets/make-secrets.sh`, `.env.example` | Sinh mật khẩu ngẫu nhiên vào `.env` (gitignore) rồi tạo Kubernetes Secret | Không mật khẩu nào nằm trong repo |
| `infra/spark.Dockerfile` | Image `gh-spark`: Spark 3.5.3 + jar Iceberg 1.6.1, hadoop-aws 3.3.4, aws-java-sdk-bundle 1.12.262, postgresql 42.7.3, kiểm SHA-1 từng jar; chép `jobs/` vào `/opt/jobs` | Ghim phiên bản. Lịch sử tag ở đầu file (0.6 chạy E1/E3, 0.7 chạy E2/E4–E6, 0.8 thêm `bronze_scale.py` cho E4b) |
| `infra/spark-operator/values.yaml` | Spark Operator (kubeflow chart 2.1.1) | Operator biến một SparkApplication YAML thành pod driver + executor |
| `infra/spark-history/history-server.yaml` | History Server đọc `s3a://spark-logs/events` | Xem lại Spark UI của job đã xong (ảnh E5, E6 đều chụp ở đây) |
| `infra/trino/values.yaml` | Trino 1 pod, heap 12 G, mỗi truy vấn tối đa 8 GB | Ban đầu 2 GB thì A1, A2 lỗi và A2 làm pod OOM, nên nâng lên 8 GB |
| `infra/trino/values-workers.yaml` | Overlay 1 coordinator + 2 worker, anti-affinity để 2 worker nằm 2 node | Chỉ dùng cho thí nghiệm mục 8.7 |
| `infra/superset/install.sh`, `superset.yaml` | Cài Superset 4.1.2 và import `dashboards/gh_dashboards.zip` | A cài; nội dung dashboard là của C |

### 3.2. Ingestion và tầng raw

`ingestion/downloader.py` (đọc kỹ docstring đầu file), chạy bằng `ingestion/k8s/download-2025-03.yaml`:
- Mỗi giờ UTC một file, giờ không đệm số 0 (`2025-03-03-0` … `-23`). Khoá object `year=YYYY/month=MM/day=DD/YYYY-MM-DD-H.json.gz`.
- Tải song song 4 luồng. Mỗi file: HTTP HEAD lấy kích thước gốc → tải về file tạm → tính sha256 → giải nén đếm dòng (đồng thời kiểm gzip không hỏng) → tải lên MinIO **nguyên vẹn**, sha256 và số dòng ghi vào metadata của object.
- **Idempotent:** object đã có và cùng kích thước → `skipped`; khác kích thước → `conflict`, không bao giờ ghi đè. 404 → `missing`. Lỗi mạng thử lại 4 lần có backoff.
- Mỗi giờ ghi một bản ghi manifest JSON vào `lakehouse/ops/ingest_manifest/date=D/hour=H.json`. Bronze (của B) dùng số dòng trong manifest để đối chiếu.
- Job thoát mã 1 nếu có `error` hoặc `conflict`, nên Kubernetes Job tự thử lại (`backoffLimit: 3`); lần thử lại bỏ qua các giờ đã xong.
- Không job nào khác ghi vào `gharchive-raw`.

### 3.3. Chạy job và theo dõi

| File | Nội dung |
|---|---|
| `scripts/submit.sh` | Kiểm đĩa trống (sự cố 02/12/2026: đầy ổ D làm WSL sập) → điền template → xoá app cũ cùng tên → `kubectl apply` → chờ `COMPLETED/FAILED` → in các dòng kết quả (`RESULT`, `BRONZE`, `SILVER`, `EQ`…) từ log driver. Biến môi trường: `TAG`, `EXEC_MEM`, `DRIVER_MEM`, `EXTRA_CONF` |
| `infra/jobs/spark-job.tmpl.yaml` | SparkApplication mẫu: cấu hình catalog `lake` (JDBC, warehouse `s3a://lakehouse/warehouse`), S3A trỏ MinIO, Secret đưa vào qua biến môi trường, bật event log và AQE, executor 1 core |
| `jobs/common/session.py` | Tạo SparkSession; trên cụm lấy user/mật khẩu catalog từ biến môi trường; chạy local thì dùng Hadoop catalog |
| `jobs/common/runlog.py` | `JobRun`: đo thời gian, ghi 1 dòng vào `lake.ops.job_runs` (tham số, App ID, số executor, số dòng vào/ra, trạng thái). Đây là log vận hành dùng cho ảnh S18 |
| `scripts/backfill.sh` | Tắt Trino (không đủ RAM chạy cùng Spark) rồi chạy lần lượt bronze → silver → typed cho một khoảng ngày |
| `experiments/lib.sh` | Hàm dùng chung cho các script thí nghiệm (tắt Trino, lấy event log…) |

### 3.4. Snapshot và chạy lại an toàn (mục 4.4 của báo cáo)

- Mọi lần ghi bảng Iceberg là **một commit nguyên tử** tạo một snapshot mới. Job chết giữa chừng thì bảng vẫn ở snapshot cũ.
- Bronze và silver ghi bằng `overwritePartitions()`: chạy lại một ngày thì thay đúng partition ngày đó (snapshot mới có `added-records` = `deleted-records`). Gold dùng `CREATE OR REPLACE`.
- Vì vậy chạy lại bất kỳ bước nào cũng không sinh trùng. Bằng chứng: ảnh S20 (chạy lại silver ngày 12/03) + S14 (bảng snapshot) + `check_day.sql`.
- Cách bronze chọn partition `source_date` để việc ghi đè an toàn là thiết kế của B; A trình bày cơ chế commit/snapshot.

### 3.5. Thí nghiệm mở rộng và chịu lỗi

| Script | Làm gì |
|---|---|
| `experiments/run_e4.sh` | Chạy `scale_query.py` (z-score tăng trưởng repo trên tuần 03-03→09, 39,1M event) với 1, 2, 4 executor, mỗi cấu hình 3 lần |
| `experiments/run_e4b.sh` + `jobs/experiments/bronze_scale.py` | Như E4 nhưng tải là bước bronze của ngày 12/03 (24 file gz, 2,73 GiB, 6.005.191 event), ghi vào bảng thử `lake.exp.bronze_scale` |
| `experiments/run_e5.sh` | 4 executor; chờ log `EQ start run=r`, sau 4 s `kubectl delete pod <executor> --grace-period=0 --force`; theo dõi pod thay thế. Biến `OUT`, `E5_CONF` để đo các cấu hình khác |
| `experiments/e5_timeline.py` | Đọc event log, in mốc: kill, executor bị gỡ, executor mới, task lỗi và lý do |
| `experiments/run_e5_node.sh` + `e5_node_timeline.py` | E5b: `docker kill k3d-gh-agent-1` (cả node chết), driver ghim ở agent-0, sau đó `docker start` lại node |
| `experiments/run_trino_workers.sh` | `single`/`workers`/`restore`: đổi cấu hình Trino bằng `helm upgrade`, chạy A1, A2, A5, A7 mỗi truy vấn 3 lần |
| `experiments/eventlog_summary.py` | Tóm tắt event log theo truy vấn SQL và theo stage (`*_execs.txt`, `*_stages.txt`) |

Quy ước đo chung: executor 1 core, heap 2 GB + overhead 1 GB; Trino tắt khi đo Spark; 3 lần mỗi cấu hình, báo trung vị; kiểm tra kết quả đúng bằng số dòng + checksum `sum(hash(...))`.

## 4. Số liệu A phải nhớ

| Nội dung | Số | Nguồn |
|---|---|---|
| Cụm | 4 node (1 server + 3 agent), k3s v1.31.5; WSL 12 CPU / 20 GB | `infra/k3d/cluster.yaml`, `infra/wsl/wslconfig.example` |
| Dữ liệu tải | 504 file, 50,42 GiB gz, 117.726.695 dòng; 0 file thiếu, 0 gzip hỏng | `docs/data/ingest_2025-03-03_2025-03-23.txt` |
| Tốc độ tải | 3,35–6,1 MB/s; 21 ngày mất 2,5–4,5 giờ | `docs/data/download_throughput.txt` |
| Chạy lại downloader | 504 `skipped` trong 44 s, không ghi đè | `docs/data-quality.md` mục 1 |
| Backfill 21 ngày | 69 phút: bronze ~34 phút (2.021 s), silver 384 s, typed 1.665 s | `docs/data/backfill_2025-03-03_2025-03-23.log` |
| E4 (truy vấn nhẹ) | 22,02 / 13,49 / 9,49 s → speedup 1,63 / 2,32 | `experiments/results/e4.csv` |
| E4b (job nặng) | 325,92 / 191,82 / 105,17 s → speedup 1,70 / 3,10; task trung vị 13,96 → 17,89 s | `experiments/results/e4b.csv`, `e4b_exec*_stages.txt` |
| E5 kill pod, mặc định | trung vị 92,95 s (mốc không lỗi 9,49 s); phát hiện mất executor 5,1–45,7 s; task đọc shuffle chờ 73–79 s | `e5.csv`, `e5_timeline.txt` |
| E5 poll 5 s | 92,84 s (không đỡ, vì chờ ở timeout shuffle) | `e5_fastdetect.csv` |
| E5 poll 5 s + timeout shuffle 10 s | 21,40 s | `e5_tuned.csv` |
| E5b tắt cả node | 401,66 s; node `NotReady` sau 31–41 s; gỡ executor sau 141–146 s (heartbeat 120 s); 0 executor thay thế | `e5_node.csv`, `e5_node_kills.csv`, `e5_node_timeline.txt` |
| Kết quả đúng khi lỗi | mọi lần: 30.441 dòng, checksum `-124742530850` (giống E4) | `e5*.csv`, `e5_node.csv` |
| Trino 1 pod vs 2 worker | A1 16,6 / 16,4; A2 19,9 / 20,5; A5 7,3 / 6,3; A7 3,5 / 3,5 s; bộ nhớ đỉnh mỗi task 3,44 → 1,73 GB | `trino_workers.csv`, `trino_*_a02.explain.txt` |

## 5. Lệnh A tự chạy để hiểu (trên máy A, Ubuntu, gốc repo)

Chuẩn bị mỗi lần: `docs/screenshots.md` mục 1 (bật Docker Desktop, `kubectl get nodes`, bật Trino, hàm `trino`).

1. **Nhìn cụm:** `kubectl get nodes -o wide`, `kubectl get pods -A -o wide | grep -v kube-system`, `helm list -A`, `kubectl top nodes`. Giải thích từng pod thuộc tầng nào của kiến trúc.
2. **Raw bất biến và idempotent:** `bash scripts/check_ingest.sh 2025-03-03 2025-03-23` (504 file); chạy lại Job tải (lệnh S08) và xem log toàn `skipped`.
3. **Một job Spark trên Kubernetes:** làm đúng S20 (chạy lại silver ngày 12/03 với 4 executor, cửa sổ kia xem pod nằm trên các node). Đọc file `/tmp/silver-0312.yaml` mà `submit.sh` vừa sinh ra để thấy SparkApplication thật.
4. **Log vận hành:** truy vấn `lake.ops.job_runs` (S18), mở History Server (S19, S21).
5. **Snapshot:** truy vấn S14 sau bước 3, thấy snapshot mới nhất `added = deleted`.
6. **Lỗi:** `OUT=e5_shot bash experiments/run_e5.sh` (S47, khoảng 5 phút, ghi ra file riêng, xoá sau). Nếu đủ thời gian: `OUT=e5_node_shot RUNS=1 bash experiments/run_e5_node.sh` (S61, khoảng 9 phút).
7. **Đọc kết quả:** `column -s, -t < experiments/results/e4.csv`, `e4b.csv`, `e5.csv`, `e5_tuned.csv`; `cat experiments/results/e5_timeline.txt`, `e5_node_timeline.txt`.

Không chạy lại `run_e4.sh`, `run_e4b.sh`, `run_e5.sh` không có `OUT=...`, hay `run_trino_workers.sh`: các script này ghi đè hoặc ghi thêm vào CSV đang dùng trong báo cáo.

## 6. Ảnh minh hoạ của mảng A

A chụp toàn bộ 63 ảnh của báo cáo (`docs/screenshots.md`). Các ảnh thuộc mảng A: S01–S04 (mục 2.2), S05–S08 (3.2), S14 (4.4, chụp sau S20), S17–S21 (6.1), S44–S46 và S60 (8.4), S47–S54 và S61 (8.5), S62 (8.7).

## 7. Mục báo cáo A phụ trách

2 Kiến trúc và triển khai; 3.2 Downloader và tầng raw; 4.4 Chạy lại an toàn và snapshot; 6.1 Pipeline Spark trên Kubernetes; 8.4 E4/E4b; 8.5 E5/E5b; 8.7 Trino; Phụ lục A Hướng dẫn tái lập.

Cách rà: đọc từng câu trong Word, mỗi con số phải tìm thấy trong file ở mục 4. Câu nào chưa hiểu thì đọc lại phần tương ứng trong `docs/architecture.md`, `docs/experiments.md` hoặc hỏi lại cả nhóm.

## 8. Câu hỏi bảo vệ dự kiến

| Câu hỏi | Ý trả lời |
|---|---|
| Một máy thì có gọi là phân tán không? | Là Kubernetes thật 4 node: scheduler xếp pod lên các node, Spark chia task cho nhiều executor ở nhiều node, kill pod hoặc tắt cả node thì hệ thống tự phục hồi (E5, E5b). Hạn chế: các node dùng chung CPU/RAM/đĩa của một máy, nên E4 và Trino 2 worker không phản ánh được phần cứng thêm vào. 3 máy nhóm không chung LAN, không có cloud |
| Vì sao không dùng Docker Compose / Airflow / Hive Metastore? | Compose bị đề cấm. Airflow: luồng chỉ 4 bước tuần tự, mỗi bước idempotent, một script + Kubernetes Job đủ. Hive Metastore: JDBC catalog trên Postgres bớt một dịch vụ, Spark và Trino đọc chung |
| Vì sao Trino chỉ 1 pod, và Spark không chạy cùng Trino? | RAM WSL 20 GB không đủ cho cả hai (Trino heap 12 G). Đã đo 1 coordinator + 2 worker: chạy phân tán thật (mỗi worker 58,9M dòng) nhưng không nhanh hơn vì CPU dùng chung; chỉ chia đôi bộ nhớ đỉnh |
| Downloader chạy lại có tải trùng không? Raw có bị sửa không? | Không: cùng kích thước thì `skipped`, khác thì `conflict` và không ghi đè; bucket có versioning; lần chạy lại 504 `skipped` trong 44 s |
| Làm sao biết file tải về không hỏng? | So kích thước với HTTP HEAD, sha256, giải nén toàn bộ để đếm dòng; bronze đối chiếu số dòng với manifest (`check=OK` cả 21 ngày) |
| Vì sao speedup E4 chỉ 2,32 với 4 executor? | Truy vấn nhẹ (~21 s CPU), chi phí cố định chiếm tỷ lệ lớn; sau shuffle chỉ còn 4–5 task; các executor dùng chung một máy và một MinIO, mỗi task chậm đi (0,24 → 0,37 s). E4b với job nặng đạt 3,10 |
| Vì sao E4b không đạt 4? | Task trung vị chậm thêm 28 % do dùng chung CPU/MinIO; gzip không chia nhỏ được, 24 file thành 6 lượt, lượt cuối chờ task chậm nhất |
| Kill executor thì dữ liệu có sai không? | Không: 9 lần kill đều ra cùng 30.441 dòng và checksum như khi không lỗi. Spark chạy lại task/stage bị mất; Iceberg chỉ công bố snapshot khi ghi xong (snapshot tăng đúng 3 mỗi application, không có commit dở) |
| Spark phục hồi bằng cơ chế nào? | (1) xin pod executor mới; (2) chạy lại task trên executor chết (`ExecutorLostFailure`) và tính lại shuffle output đã mất (`Resubmitted`), vì không có external shuffle service; (3) stage sau không đọc được shuffle (`FetchFailed`) thì chạy lại stage cha |
| Vì sao mất 93 s trong khi job chỉ 9,5 s? | Thời gian nằm ở chờ chứ không ở tính lại: driver phát hiện chậm (poll 30 s + 30 s) và task đọc shuffle chờ timeout kết nối 120 s. Poll 5 s không đỡ; hạ timeout shuffle còn 10 s thì còn 21 s. Đánh đổi: timeout ngắn dễ báo nhầm trên mạng chậm |
| Tắt cả node khác kill pod thế nào? | Pod vẫn `Running` trong API server vì kubelet chết, Spark chỉ biết qua heartbeat (120 s) → 401 s, gấp 4 lần; không có executor thay thế; một task cũ treo chiếm core. Cách giảm: hạ `spark.network.timeout`, external/remote shuffle service, cho Kubernetes xoá pod trên node chết nhanh hơn |
| Nếu có cụm nhiều máy thật thì sao? | Mỗi node mang thêm CPU/RAM/băng thông riêng, speedup E4b và Trino 2 worker sẽ gần tuyến tính hơn; nhưng shuffle qua mạng thật tốn hơn. Cấu hình k3s nhiều máy nằm trong hướng mở rộng |

## 9. Việc thực tế của A

1. Chụp toàn bộ ảnh S01–S63 theo `docs/screenshots.md`: làm các ảnh cần Trino trước, gom các ảnh có chạy Spark (S20, S47, S61) vào cuối.
2. Soạn kịch bản demo theo từng phần của đề; chốt cách demo "nạp ngày mới" mà không làm đổi số liệu trong báo cáo (nạp vào namespace riêng, hoặc rollback snapshot Iceberg sau demo).
3. Ghép ảnh vào báo cáo Word, cập nhật mục lục; rà mọi số liệu đều truy được về file nguồn; sửa theo ghi chú đọc soát của B.
4. Đọc `docs/repro-notes.md` của C và sửa `README.md` chỗ nào C vấp.
5. Giữ cụm ổn định trong các buổi tập demo (README mục "Sau khi khởi động lại máy" nếu Docker Desktop tắt).
6. Khi tập demo: tự gõ lệnh và trình bày mảng A (cụm và các pod; tải lại toàn `skipped`; một job chạy trên nhiều node; kill executor giữa chừng mà kết quả không đổi).
7. Sau khi chụp đủ ảnh: dọn bảng `lake.exp.*` và Parquet của E1 trong MinIO (**hỏi cả nhóm trước**), xoá nhánh local `backup/before-cleanup`.

## 10. Đọc thêm

`docs/architecture.md` (toàn bộ), `docs/experiments.md` mục E4, E4b, E5, E5b, Trino; `README.md` (11 bước cài đặt); `docs/transformation-spec.md` mục 2 và 8.
