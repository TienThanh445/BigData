# Kiến trúc và quy mô dữ liệu

## 0. Kiến trúc hệ thống

```
                    data.gharchive.org  (file giờ .json.gz)
                              │
┌─ Windows 11 + WSL2 (12 CPU, 20 GB) ─ Docker Desktop ─ k3d: 1 server + 3 agent (k3s v1.31.5) ─────────┐
│                             ▼                                                                         │
│  orchestration   Job download-2025-03 (ingestion/downloader.py)                                       │
│                             │ file gốc + sha256 + số dòng           manifest JSON                     │
│                             ▼                                            ▼                            │
│  storage         MinIO ── gharchive-raw (versioning, bất biến) ── lakehouse (Iceberg warehouse, ops) ─ spark-logs
│                  Postgres pg-0 ── database iceberg (Iceberg JDBC catalog `lake`), database superset   │
│                             │                                                                         │
│  processing      Spark Operator ─► SparkApplication (driver + 1–4 executor, 1 core mỗi executor)      │
│                  bronze → silver → silver typed → gold; analytics/experiments ghi lake.exp.*          │
│                  Spark History Server (đọc s3a://spark-logs/events)                                   │
│                             │                                                                         │
│  serving         Trino 476 (1 pod, coordinator kiêm worker) ─► Superset 4.1.2 (2 dashboard)           │
└───────────────────────────────────────────────────────────────────────────────────────────────────────┘
        Người dùng: kubectl port-forward → Trino CLI, Superset :8088, History Server :18080
```

| Tầng | Thành phần | Vai trò | Tài nguyên (request / limit) | Cấu hình |
|---|---|---|---|---|
| Ingestion | Kubernetes Job + `downloader.py` | tải song song từng giờ, kiểm gzip, sha256, idempotent, ghi manifest | 1 pod | `ingestion/` |
| Object storage | MinIO standalone | raw bất biến, file Iceberg, event log Spark | 1 Gi / 2 Gi RAM, PVC 150 Gi (`local-path-retain`) | `infra/minio/` |
| Catalog | Postgres 16.4 | Iceberg JDBC catalog (không dùng Hive Metastore); metadata Superset | 512 Mi / 1 Gi | `infra/postgres/` |
| Table format | Iceberg 1.6.1, Parquet zstd | bronze / silver / gold, ghi nguyên tử, ghi đè theo partition | | `jobs/` |
| Xử lý | Spark 3.5.3 trên Spark Operator 2.1.1 | job batch theo ngày, gold, thí nghiệm | executor 1 core, 3 GB (pipeline) hoặc 2 GB + 1 GB overhead (thí nghiệm) | `infra/spark.Dockerfile`, `infra/jobs/spark-job.tmpl.yaml`, `scripts/submit.sh` |
| Giám sát | Spark History Server, `kubectl top`, `lake.ops.job_runs` | xem lại Spark UI, thời gian mỗi job | 1 Gi / 1,5 Gi | `infra/spark-history/` |
| Serving | Trino 476 | SQL trên Iceberg cho phân tích và dashboard | 4 Gi / 14 Gi (heap 12 G) | `infra/trino/values.yaml` |
| Dashboard | Superset 4.1.2 | 2 trang trên bảng gold | 768 Mi / 2 Gi | `infra/superset/` |

Vì sao chọn như vậy:
- **Kubernetes trên một máy (k3d nhiều node)**: k3d chạy Kubernetes thật (4 node, Spark Operator, Service, PVC); pod executor được xếp lên các node khác nhau và có thể tắt hẳn một node để thử chịu lỗi. Cả cụm dựng lại bằng một file cấu hình, chuyển sang cụm nhiều máy hay cloud không cần sửa manifest hay code. Giới hạn: các node dùng chung CPU, RAM và đĩa của một máy. Hạn chế này ảnh hưởng tới E4 (scale-out) và được phân tích trong `docs/experiments.md`.
- **Iceberg JDBC catalog trên Postgres** thay cho Hive Metastore: bớt một dịch vụ, Spark và Trino đều đọc cùng catalog `lake`.
- **Trino 1 pod** và **Spark không chạy cùng lúc với Trino**: hai bên không cần chạy song song, nên một pod coordinator kiêm worker đủ cho truy vấn và dashboard, cấu hình đơn giản. Các script backfill và thí nghiệm tự scale Trino về 0. Cấu hình 1 coordinator + 2 worker (`infra/trino/values-workers.yaml`) đã được đo thử: truy vấn chạy phân tán trên 2 node nhưng không nhanh hơn, vì mọi node dùng chung CPU của một máy (`docs/experiments.md`, mục Trino). Vì vậy giữ 1 pod.
- **Kubernetes Job + script backfill** thay cho Airflow: luồng chỉ có 4 bước tuần tự theo ngày, mỗi bước idempotent, nên một script là đủ; bớt được một dịch vụ nặng.
- Image chính thức của MinIO và Bitnami không còn trên Docker Hub (kiểm tra 30/11/2026), nên dùng `bitnamilegacy/minio` và `postgres:16.4` với manifest tự viết.

Luồng dữ liệu chi tiết từng cột: `docs/transformation-spec.md`. Cài đặt: `README.md`.

## 1. Đo dữ liệu mẫu (Bước 0)

Lệnh tái lập (Git Bash, ở thư mục gốc repo):

```bash
mkdir -p sample/2025-03-12 && cd sample/2025-03-12
for h in $(seq 0 23); do curl -sfSLO https://data.gharchive.org/2025-03-12-$h.json.gz; done
cd ../..
python -I scripts/measure_sample.py sample/2025-03-12
```

Kết quả (`docs/data/sample_2025-03-12.txt`), ngày thứ Tư 12/03/2025:

| Chỉ số | Giá trị |
|---|---|
| Số file | 24 (đủ 0–23h), không có file gzip hỏng |
| Dung lượng nén (gz) | **2,73 GiB/ngày** |
| Dung lượng JSON giải nén | 20,3 GiB/ngày (tỷ lệ nén 7,4×) |
| Số event | **6.005.191 event/ngày**, 0 dòng hỏng |
| PushEvent | 62,9 % |
| `payload.commits`, `payload.size` của PushEvent | có ở 100 % event |
| `author_association` ở issue/PR/comment | có ở 100 % object |

Thời gian tải 1 ngày từ máy chính: ~873 s (~3,2 MB/s).

## 2. Biến động dữ liệu theo thời gian — phát hiện quan trọng

Kích thước file giờ 15 UTC ngày 12 mỗi tháng (HTTP HEAD, `docs/data/probe_monthly_h15.csv`):

| Thời điểm | MB (giờ 15) | Ghi chú |
|---|---|---|
| 2024-06 | 131 | |
| 2025-01 → 2025-09 | 73–154 | ổn định ~100 MB |
| 2025-10-12 | 0,1 | gần như trống |
| 2025-11 → 2026-04 | 26–52 | giảm còn ~1/3 |
| 2026-05 → 2026-10 | 14–37 | |
| 2026-11 | 2,7–4,2 | |

Đo thử 1 giờ gần đây `2026-11-18-15` (`docs/data/sample_2026-11-18-15.txt`): chỉ **4.500 event**, **không còn PushEvent, CreateEvent, DeleteEvent**, `author_association` 0 %.

Hệ quả: dữ liệu sau mốc 07/10/2025 vừa thiếu field (GitHub bỏ `payload.commits`, `size`, `distinct_size` của PushEvent và `author_association` từ 07/10/2025), vừa ít event hơn nhiều và lệch thành phần event type. Muốn đạt 100M event với đủ field thì phải lấy dữ liệu **trước 10/2025**.

## 3. Khoảng thời gian dữ liệu (đã chốt 30/11/2026)

**2025-03-03 (thứ Hai) → 2025-03-23 (Chủ nhật): 21 ngày = 3 tuần trọn vẹn.**

Ước lượng (`docs/data/probe_2025-03_h12.csv`, quy đổi theo tỷ lệ kích thước file giờ 12 so với ngày mẫu 12/03):

| Tập | Ngày | Ước tính event | Ước tính raw gz |
|---|---|---|---|
| E2 – 10M | 03-03 → 03-04 | ~12,8M | ~5,8 GiB |
| E2 – 50M | 03-03 → 03-11 | ~49,4M | ~22 GiB |
| E1/E3 – tập con 1 tuần | 03-03 → 03-09 | ~36,4M | ~16,5 GiB |
| E2 – 100M+ (toàn bộ) | 03-03 → 03-23 | **~112M** | **~51 GiB** |

Phép tính: tổng byte giờ 12 của 21 ngày / byte giờ 12 ngày 12/03 = 18,64 "ngày tương đương" × 6,005M event = 112M; × 2,73 GiB = 50,8 GiB. Sai số dự kiến ±15 % (chỉ lấy mẫu 1 giờ/ngày); số chính xác sẽ có từ manifest ở Bước 7.

**Số đo thật sau khi tải (01/12/2026)**, theo manifest (`docs/data/ingest_2025-03-03_2025-03-23.txt`, lệnh `bash scripts/check_ingest.sh 2025-03-03 2025-03-23`). Mỗi dòng của file gz là một event:

| Tập | Ngày | Event (dòng) | Raw gz |
|---|---|---|---|
| E2 – 10M | 03-03 → 03-04 | 11.683.140 | 5,77 GiB |
| E2 – 50M | 03-03 → 03-11 | 51.007.849 | 22,55 GiB |
| E1/E3 – tập con 1 tuần | 03-03 → 03-09 | 39.099.604 | 16,70 GiB |
| E2 – 100M+ (toàn bộ) | 03-03 → 03-23 | **117.726.695** | **50,42 GiB** (504 file) |

Ước lượng thấp hơn số thật khoảng 5 %. Thứ Bảy và Chủ nhật có ~4,8–5,0M event mỗi ngày, ngày thường có ~5,7–6,0M.

Ngân sách đĩa (2–2,5 × raw): ~100–130 GiB cho MinIO + bảng Iceberg + log.

Lý do chọn:
- Trước mốc 07/10/2025 → đủ `payload.commits`, `size`, `author_association`; không phải xử lý schema lẫn lộn.
- 3 tuần trọn → cân bằng ngày thường/cuối tuần (cuối tuần ~60 % ngày thường), phục vụ phân tích phân bố thời gian.
- Cả 31 ngày tháng 3/2025 đều có file giờ 12 với kích thước bình thường (mới kiểm tra 1 giờ/ngày; đủ 24 giờ sẽ xác nhận qua manifest).
- Cùng tháng với ngày mẫu → `jobs/smoke.py` và test local dùng lại được `sample/2025-03-12`.
