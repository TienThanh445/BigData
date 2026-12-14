# GH Archive Lakehouse — Project 3 (Big Data Storage and Processing, SoICT – HUST)

Mining the global open-source ecosystem from raw GH Archive files:
Ingestion → MinIO (raw, immutable) → Iceberg (bronze/silver/gold) → Spark on Kubernetes → Trino → Superset.

Dữ liệu: 21 ngày GH Archive 2025-03-03 → 2025-03-23, 504 file giờ, 50,42 GiB gz, 117.726.695 event. Báo cáo nộp riêng; link repo này nằm trong báo cáo. Tài liệu trong repo: `docs/architecture.md` (kiến trúc, quy mô dữ liệu), `docs/event-schema.md`, `docs/transformation-spec.md`, `docs/data-quality.md`, `docs/analytics.md` (A1–A9), `docs/data/analytics-check.md` (kiểm chứng kết quả với GitHub và Hacker News), `docs/experiments.md` (E1–E7).

## Cấu trúc repo

| Thư mục | Nội dung |
|---|---|
| `infra/` | Helm values, manifests, `spark.Dockerfile`, `jobs/*.yaml` (SparkApplication) |
| `ingestion/` | `downloader.py`, Dockerfile, Kubernetes Job tải GH Archive |
| `jobs/bronze`, `jobs/silver`, `jobs/gold` | Spark jobs của từng tầng |
| `jobs/analytics/` | SQL phân tích A1–A9 chạy trên Trino; kết quả và `EXPLAIN ANALYZE` trong `results/` |
| `jobs/experiments/` | Spark jobs của thí nghiệm |
| `dashboards/` | Export Superset, script dựng lại và kiểm tra dashboard |
| `experiments/` | `run_eN.sh`, kết quả và log trong `results/`, biểu đồ trong `figures/` |
| `scripts/` | Backfill, submit job, SQL kiểm tra dữ liệu, đo dữ liệu mẫu, kiểm chứng với nguồn ngoài |
| `docs/` | Kiến trúc (`figures/architecture.svg`), event schema, transformation spec, data quality, kết quả phân tích và thí nghiệm; `docs/data/` chứa các file kết quả đo |

## Cài đặt từ đầu

Đã chạy trên 1 máy Windows 11 Home (8 nhân/16 luồng, 28 GB RAM): cụm k3d 1 server + 3 agent trong WSL2, Docker Desktop làm runtime. Mọi lệnh `bash` chạy trong Ubuntu (WSL), ở gốc repo. Mỗi bước có một lệnh kiểm tra; chỉ sang bước sau khi kiểm tra đạt.

**Tài nguyên cần có:** WSL nhận 12 CPU và 20 GB RAM (`infra/wsl/wslconfig.example`); khoảng 150 GB đĩa trống cho dữ liệu đủ 21 ngày (raw 50 GiB, cộng bảng Iceberg và log; PVC MinIO khai báo 150 Gi); nếu chỉ dựng với 1 ngày (mục "Tái dựng nhanh với 1 ngày dữ liệu") thì dữ liệu chỉ khoảng 5 GB (raw 2,7 GiB, bronze 2 GB), cộng vài GB image Docker. Thời gian: tải raw 2,5–4,5 giờ tuỳ mạng, pipeline khoảng 70 phút, gold 4 phút.

| Thành phần | Phiên bản (cố định trong repo) |
|---|---|
| k3d / k3s | v5.8.3 / v1.31.5-k3s1 |
| helm, kubectl | v3.18.4, v1.31.5 |
| MinIO | `bitnamilegacy/minio:2025.7.23-debian-12-r5` (image `minio/minio` không còn trên Docker Hub) |
| Postgres (Iceberg JDBC catalog) | `postgres:16.4` |
| Spark + Iceberg | Spark 3.5.3, Iceberg 1.6.1, hadoop-aws 3.3.4, image tự build `gh-spark:0.7` (E7 dùng tag `0.9`, cùng Dockerfile) |
| Spark Operator | kubeflow chart 2.1.1 |
| Trino | chart 1.40.0 (Trino 476), 1 pod |
| Superset | 4.1.2, image tự build `gh-superset:4.1.2-1` |

**1. WSL và công cụ** (một lần; PowerShell rồi Ubuntu)

- Chép `infra/wsl/wslconfig.example` thành `%USERPROFILE%\.wslconfig` (WSL nhận 12 CPU, 20 GB RAM, swap ở D), rồi `wsl --shutdown`.
- Cài Ubuntu 24.04 (đặt ở ổ D nếu ổ C ít chỗ). Trong Docker Desktop bật *WSL integration* cho Ubuntu, và chuyển ổ đĩa ảo của Docker sang D.
- Cài công cụ (có kiểm sha256): `wsl -d Ubuntu-24.04 -u root -- bash infra/wsl/install-tools.sh`.
- Kiểm tra: `k3d version`, `helm version`, `kubectl version --client`.

**2. Cụm k3d**

```bash
sudo mkdir -p /srv/k3d-gh/storage                 # dữ liệu PVC nằm ngoài node, còn nguyên khi tạo lại cụm
k3d cluster create --config infra/k3d/cluster.yaml
kubectl apply -f infra/k3d/namespaces.yaml -f infra/k3d/storageclass-retain.yaml
```

Kiểm tra: `kubectl get nodes` có 4 node `Ready`, `kubectl top nodes` chạy được. Registry của cụm: đẩy image lên `localhost:5000/...`, pod kéo về bằng `gh-registry:5000/...`.

**3. Secret, MinIO, Postgres**

```bash
bash infra/secrets/make-secrets.sh                 # sinh .env (gitignored) với mật khẩu ngẫu nhiên, tạo Secret
kubectl apply -f infra/minio/minio.yaml -f infra/postgres/postgres.yaml
kubectl apply -f infra/minio/init-buckets-job.yaml # bucket gharchive-raw (bật versioning), lakehouse, spark-logs
```

Kiểm tra: `kubectl -n storage get job minio-init-buckets` có `COMPLETIONS 1/1` (log của job in 3 bucket và trạng thái versioning của `gharchive-raw`); `kubectl -n storage exec pg-0 -- psql -U iceberg -d iceberg -c 'select version()'`.

**4. Image**

```bash
docker build -f infra/spark.Dockerfile -t localhost:5000/gh-spark:0.7 . && docker push localhost:5000/gh-spark:0.7
docker build -t localhost:5000/gh-downloader:0.2 ingestion/ && docker push localhost:5000/gh-downloader:0.2
```

**5. Spark Operator, smoke test, History Server**

```bash
helm repo add spark-operator https://kubeflow.github.io/spark-operator
helm install spark-operator spark-operator/spark-operator --version 2.1.1 -n processing -f infra/spark-operator/values.yaml
kubectl apply -f infra/jobs/smoke.yaml
kubectl -n processing get sparkapplications -w          # chờ COMPLETED
kubectl -n processing logs smoke-driver | grep SMOKE_COUNT   # kết quả đúng: SMOKE_COUNT 1000
kubectl apply -f infra/spark-history/history-server.yaml
```

**6. Trino**

```bash
helm repo add trino https://trinodb.github.io/charts
helm install trino trino/trino --version 1.40.0 -n serving -f infra/trino/values.yaml
kubectl -n serving exec -it deploy/trino-coordinator -- trino --execute "SELECT count(*) FROM lake.test.smoke"   # 1000
```

**7. Tải dữ liệu raw** (khoảng 2,5–4,5 giờ tuỳ mạng; giờ đã có thì bỏ qua)

```bash
kubectl apply -f ingestion/k8s/download-2025-03.yaml
kubectl -n orchestration logs -f job/download-2025-03
bash scripts/check_ingest.sh 2025-03-03 2025-03-23       # đúng: TOTAL objects=504 raw=50.42 GiB lines=117726695
```

Muốn thử nhanh với 1 ngày: `ingestion/k8s/download-test-2025-03-12.yaml` (khoảng 10 phút).

**8. Bronze → silver → silver theo loại** (khoảng 70 phút cho 21 ngày, 4 executor)

```bash
bash scripts/backfill.sh 2025-03-03 2025-03-23 4
kubectl -n serving scale deploy/trino-coordinator --replicas=1
kubectl -n serving exec -i deploy/trino-coordinator -- trino --output-format=ALIGNED < scripts/check_backfill.sql
```

Kiểm tra (so với `docs/data/backfill_check_2025-03.txt`): 21 ngày đủ, quarantine 0, cột `typed_check` toàn `OK`, bronze 117.726.695, silver 117.726.613. Chạy một ngày: `bash scripts/submit.sh bronze-0312 4 jobs/bronze/load_day.py --start 2025-03-12` (tương tự cho `jobs/silver/events.py`, `jobs/silver/typed.py`), kiểm tra bằng `scripts/check_day.sql`.

**9. Gold và phân tích**

```bash
kubectl -n serving scale deploy/trino-coordinator --replicas=0
bash scripts/submit.sh gold-build 4 jobs/gold/build.py   # khoảng 4 phút; số dòng mỗi bảng: docs/data/gold_build.txt
kubectl -n serving scale deploy/trino-coordinator --replicas=1
bash scripts/run_analytics.sh                            # A1–A9 → jobs/analytics/results/
```

Kiểm tra chất lượng dữ liệu và schema (kết quả trong `docs/data/`):

```bash
kubectl -n serving exec -i deploy/trino-coordinator -- trino --output-format=ALIGNED < scripts/schema_profile.sql
kubectl -n serving exec -i deploy/trino-coordinator -- trino --output-format=ALIGNED < scripts/data_quality.sql
```

**10. Dashboard**: mục Dashboard (Superset) bên dưới.

**11. Thí nghiệm E1–E8**: `experiments/README.md` (điều kiện chuẩn, lệnh, thời gian chạy; E7 compaction và E8 schema evolution là mục tiêu mở rộng, E7 cần image `gh-spark:0.9`, E8 chỉ cần Trino). Trước khi đo phải tắt Trino và Superset.

Spark và Trino không chạy cùng lúc: `scripts/backfill.sh` và các script thí nghiệm tự scale Trino về 0; chạy phân tích thì scale lên lại 1.

## Tái dựng nhanh với 1 ngày dữ liệu

Để kiểm tra hệ thống dựng lại được mà không phải tải 21 ngày. Làm bước 1–6 như trên, rồi:

```bash
kubectl apply -f ingestion/k8s/download-test-2025-03-12.yaml       # tải 24 file của ngày 12/03, khoảng 10 phút
bash scripts/check_ingest.sh 2025-03-12 2025-03-12                  # đúng: objects=24, lines=6005191
kubectl -n serving scale deploy/trino-coordinator --replicas=0      # Spark và Trino không chạy cùng lúc
bash scripts/submit.sh bronze-0312 4 jobs/bronze/load_day.py --start 2025-03-12
bash scripts/submit.sh silver-0312 4 jobs/silver/events.py --start 2025-03-12
bash scripts/submit.sh typed-0312 4 jobs/silver/typed.py --start 2025-03-12
bash scripts/submit.sh gold-build 4 jobs/gold/build.py
kubectl -n serving scale deploy/trino-coordinator --replicas=1
kubectl -n serving exec -i deploy/trino-coordinator -- trino --output-format=ALIGNED < scripts/check_day.sql
```

Đúng: bronze 6.005.191 dòng, silver 6.005.190, các bảng theo loại `OK` (so với `docs/data/day_run_2025-03-12.txt`). Sau đó chạy dashboard (bước 10) và các truy vấn trong `jobs/analytics/`; số liệu chỉ của 1 ngày nên khác báo cáo.

## Sau khi khởi động lại máy

Docker Desktop có thể bật các node k3d trước khi Ubuntu WSL sẵn sàng. Khi đó thư mục dữ liệu `/srv/k3d-gh/storage` không được gắn vào node, và MinIO báo `Permission denied`. Dữ liệu vẫn còn trên đĩa. Mở Ubuntu rồi chạy:

```bash
k3d cluster stop gh && k3d cluster start gh
kubectl -n storage rollout restart deploy/minio
kubectl -n storage delete pod pg-0
bash scripts/check_ingest.sh 2025-03-23   # kết quả đúng: objects=24
```

Nếu `kubectl logs` hoặc `kubectl exec` báo `x509: certificate is valid for ..., not 172.27.0.x`, nghĩa là sau khi khởi động lại, node đổi IP nhưng chứng chỉ kubelet vẫn là chứng chỉ cũ. Tạo lại chứng chỉ trên từng node, rồi khởi động lại các node: server trước, chờ khoảng 20 giây rồi mới tới các agent.

```bash
for n in k3d-gh-server-0 k3d-gh-agent-0 k3d-gh-agent-1 k3d-gh-agent-2; do
  docker exec $n sh -c 'd=/var/lib/rancher/k3s/agent; mkdir -p $d/old-certs; mv $d/serving-kubelet.* $d/old-certs/'
done
docker restart k3d-gh-server-0; sleep 20; docker restart k3d-gh-agent-0 k3d-gh-agent-1 k3d-gh-agent-2
```

## Xem lại Spark UI của các job đã chạy (History Server)

```bash
kubectl apply -f infra/spark-history/history-server.yaml        # một lần
kubectl -n processing port-forward svc/spark-history 18080:18080
```

Mở `http://localhost:18080` trên Windows. History Server đọc event log trong `s3a://spark-logs/events`, nên xem lại được mọi job đã chạy: tab Jobs, Stages, Executors và SQL (sơ đồ DAG). Các ảnh Spark UI trong báo cáo đều chụp ở đây, sau khi job đã chạy xong.

## Dashboard (Superset)

Superset 4.1.2, 1 pod trong namespace `serving`, đọc các bảng `lake.gold.*` qua Trino. Metadata (user, chart, dashboard) nằm trong database `superset` của Postgres. Cài (chạy ở gốc repo, trong Ubuntu):

```bash
docker build -f infra/superset/superset.Dockerfile -t localhost:5000/gh-superset:4.1.2-1 .   # một lần
docker push localhost:5000/gh-superset:4.1.2-1
bash infra/superset/install.sh
```

`install.sh` tạo secret `superset-creds` (sinh `SUPERSET_SECRET_KEY`, `SUPERSET_ADMIN_PASSWORD` vào `.env` nếu chưa có), tạo database `superset`, áp `infra/superset/superset.yaml`, chờ pod sẵn sàng, rồi import `dashboards/gh_dashboards.zip`. Lần đầu mất vài phút (init container chạy migration của Superset). Trino phải đang chạy (`kubectl -n serving scale deploy/trino-coordinator --replicas=1`).

```bash
kubectl -n serving port-forward svc/superset 8088:8088
```

Mở `http://localhost:8088`, đăng nhập `admin`, mật khẩu là `SUPERSET_ADMIN_PASSWORD` trong `.env`. Có 2 dashboard: *GH Archive – Tổng quan* và *GH Archive – Repo tăng nhanh & cộng đồng*. Muốn dựng lại dashboard từ đầu (vd. sau khi sửa biểu đồ), giữ port-forward và chạy `python3 dashboards/build_dashboards.py`; script tạo lại 2 dashboard qua REST API và ghi lại file export `dashboards/gh_dashboards.zip`.

Khi đo Spark, tắt Superset và Trino để giải phóng RAM: `kubectl -n serving scale deploy/superset deploy/trino-coordinator --replicas=0`.
