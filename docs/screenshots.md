# Checklist chụp ảnh cho báo cáo

Mỗi ảnh ghi: chạy ở đâu, lệnh hoặc thao tác, kết quả đúng trông thế nào, và điền vào mục nào của báo cáo. Mọi ảnh chụp **trên máy A** (cụm có đủ dữ liệu 21 ngày).

A chụp toàn bộ ảnh. Bảng dưới chỉ để biết ảnh nào thuộc mảng nào trong phân công của báo cáo (`docs/team/README.md`), giúp mỗi người biết ảnh minh hoạ cho phần mình trình bày:

| Mảng | Ảnh | Mục báo cáo |
|---|---|---|
| A – Hạ tầng, mở rộng, chịu lỗi | S01–S08, S14, S17–S21, S44–S54, S60–S62 | 2, 3.2, 4.4, 6.1, 8.4, 8.5, 8.7 |
| B – Dữ liệu, lưu trữ, định dạng | S09–S13, S15, S16, S36–S38, S41–S43 | 4.1–4.3, 5, 8.1, 8.3 |
| C – Phân tích, dashboard | S22–S35, S39, S40, S55–S59, S63 | 6.2, 7, 8.2, 8.6 |

Lưu ảnh vào `docs/screenshots/` với tên `Sxx-<mô-tả-ngắn>.png`, ví dụ `S01-nodes.png`. Nếu kết quả khác với cột "Kết quả đúng", **đừng chụp**: ghi lại lệnh và kết quả thật để kiểm tra lại.

Ảnh không được lộ mật khẩu: không chụp màn hình lúc đang mở file `.env` hoặc lúc gõ mật khẩu.

---

## 0. Cấu trúc báo cáo dùng để đánh số mục

Các ảnh dưới đây gắn vào mục theo dàn ý này. Dàn ý bám theo tiêu chí chấm của đề.

| Mục | Nội dung |
|---|---|
| 1 | Giới thiệu: đề bài, câu hỏi nghiệp vụ |
| 2 | Kiến trúc và triển khai: 2.1 sơ đồ; 2.2 cụm Kubernetes; 2.3 lý do lựa chọn |
| 3 | Thu thập dữ liệu: 3.1 chọn khoảng dữ liệu; 3.2 downloader và tầng raw bất biến |
| 4 | Dữ liệu bán cấu trúc và thiết kế lưu trữ: 4.1 event schema; 4.2 raw → bronze → silver → gold; 4.3 trường chung và trường riêng; 4.4 chạy lại an toàn, snapshot Iceberg |
| 5 | Chất lượng dữ liệu |
| 6 | Xử lý phân tán và phân tích: 6.1 pipeline Spark trên Kubernetes; 6.2 phân tích A1–A9 |
| 7 | Dashboard |
| 8 | Thí nghiệm: 8.1 E1 … 8.6 E6 (8.4 có thêm E4b, 8.5 có thêm E5b); 8.7 Trino 1 pod và 2 worker |
| 9 | Hạn chế và khác biệt so với đề |
| 10 | Kết luận |
| 11 | Phân công công việc (không có ảnh); Phụ lục A: hướng dẫn tái lập; Phụ lục B: truy vết số liệu |

---

## 1. Chuẩn bị (mỗi lần ngồi chụp)

1. Bật Docker Desktop, chờ biểu tượng chuyển sang trạng thái chạy.
2. Mở Ubuntu (WSL), vào gốc repo:
   ```bash
   cd "/mnt/d/TLHT(real)/2026.1/BigData/gh-archive-handoff"
   kubectl get nodes
   ```
   Nếu node chưa `Ready`, MinIO báo `Permission denied`, hoặc `kubectl logs` báo lỗi `x509`: làm theo `README.md` mục "Sau khi khởi động lại máy".
3. Bật Trino (Trino và Spark không chạy cùng lúc; các ảnh có chạy Spark sẽ ghi rõ lúc nào tắt Trino):
   ```bash
   kubectl -n serving scale deploy/trino-coordinator --replicas=1
   kubectl -n serving rollout status deploy/trino-coordinator
   ```
4. Định nghĩa lệnh tắt `trino` cho cửa sổ Ubuntu đang dùng (phải chạy lại mỗi khi mở cửa sổ mới):
   ```bash
   trino() { kubectl -n serving exec -i deploy/trino-coordinator -- trino --output-format=ALIGNED "$@" 2> >(grep -v -e jline -e 'dumb terminal' >&2); }
   ```
   Từ đây `trino < file.sql` chạy file SQL trên Trino trong cụm, `trino --execute "..."` chạy một câu lệnh.
5. Các giao diện web cần `port-forward`. Mỗi lệnh chạy trong **một cửa sổ Ubuntu riêng** và để nguyên cửa sổ đó (MinIO không cần: bản `bitnamilegacy/minio:2025.7.23` không có giao diện Console, cổng 9001 không mở; S07 chụp bằng `mc`):

   | Giao diện | Lệnh | Mở trên Windows |
   |---|---|---|
   | Spark History Server | `kubectl -n processing port-forward svc/spark-history 18080:18080` | `http://localhost:18080` |
   | Superset | `kubectl -n serving port-forward svc/superset 8088:8088` | `http://localhost:8088` |

   Nếu port-forward bị ngắt (Docker Desktop tắt, máy ngủ), chạy lại lệnh.
6. Ảnh terminal: phóng to cửa sổ cho đủ bảng; nếu bảng dài, chụp phần đầu (có tiêu đề cột) là đủ trừ khi ghi khác.

Thứ tự chụp từng bước, có lệnh gõ sẵn cho cả phần chuẩn bị: [`screenshots-lo-trinh.md`](screenshots-lo-trinh.md) (2 buổi, khoảng 3–3,5 giờ).

---

## 2. Kiến trúc và cụm Kubernetes (mục 2 của báo cáo)

### S01. Các node của cụm
- **Chạy ở:** Ubuntu, gốc repo.
- **Lệnh:** `kubectl get nodes -o wide`
- **Kết quả đúng:** 4 node `k3d-gh-server-0`, `k3d-gh-agent-0`, `k3d-gh-agent-1`, `k3d-gh-agent-2`, cột STATUS đều `Ready`, VERSION `v1.31.5+k3s1`.
- **Điền vào:** 2.2.

### S02. Các thành phần đang chạy
- **Chạy ở:** Ubuntu.
- **Lệnh:** `kubectl get pods -A -o wide | grep -v kube-system`
- **Kết quả đúng:** namespace `storage` có pod `minio-…` và `pg-0`; `processing` có pod của Spark Operator (controller, webhook) và `spark-history-…`; `serving` có `trino-coordinator-…` và `superset-…`. Tất cả `Running`; cột NODE cho thấy pod nằm rải trên nhiều node.
- **Điền vào:** 2.2.

### S03. Phiên bản đã ghim (Helm)
- **Chạy ở:** Ubuntu.
- **Lệnh:** `helm list -A`
- **Kết quả đúng:** `spark-operator` chart `spark-operator-2.1.1` (namespace `processing`), `trino` chart `trino-1.40.0`, APP VERSION 476 (namespace `serving`), STATUS `deployed`.
- **Điền vào:** 2.2 hoặc Phụ lục.

### S04. Tài nguyên các node
- **Chạy ở:** Ubuntu.
- **Lệnh:** `kubectl top nodes`
- **Kết quả đúng:** bảng 4 node với CPU(cores), CPU%, MEMORY(bytes), MEMORY%. Số cụ thể tuỳ lúc chụp.
- **Điền vào:** 2.2 (cho thấy có giám sát tài nguyên).

---

## 3. Thu thập dữ liệu (mục 3)

### S05. Ba bucket và versioning của raw
- **Chạy ở:** Ubuntu. Chạy lại job khởi tạo bucket; job này an toàn khi chạy lại (bucket đã có thì bỏ qua, không xoá gì).
- **Lệnh:**
  ```bash
  kubectl -n storage delete job minio-init-buckets --ignore-not-found
  kubectl apply -f infra/minio/init-buckets-job.yaml
  kubectl -n storage wait --for=condition=complete job/minio-init-buckets --timeout=180s
  kubectl -n storage logs job/minio-init-buckets
  ```
- **Kết quả đúng:** log có dòng `lake/gharchive-raw versioning is enabled`, và danh sách `mc ls lake` có 3 bucket `gharchive-raw/`, `lakehouse/`, `spark-logs/` với ngày tạo `2026-11-30`. Dòng `Bucket created successfully` vẫn hiện dù bucket đã có (đó là cách `mc mb --ignore-existing` in ra; không tạo lại, không xoá gì).
- **Điền vào:** 3.2.

### S06. Raw đủ 504 file
- **Chạy ở:** Ubuntu.
- **Lệnh:** `bash scripts/check_ingest.sh 2025-03-03 2025-03-23`
- **Kết quả đúng:** 21 dòng, mỗi ngày `objects=24` và manifest đều `ok` (riêng 12/03 là `skipped`, vì ngày này đã tải ở lần thử trước). Dòng cuối: `TOTAL objects=504 raw=50.42 GiB lines=117726695` (khoảng 50 giây). Tổng chính xác là 54.135.611.503 byte = 50,42 GiB (cộng tay 21 số đã làm tròn theo ngày sẽ ra 50,43, lệch do làm tròn).
- **Điền vào:** 3.2.

### S07. Cấu trúc thư mục raw trên MinIO
- **Chạy ở:** Ubuntu. Lệnh `mc` chạy ngay trong pod MinIO (alias `local` có sẵn), không cần mật khẩu hay port-forward.
- **Lệnh:**
  ```bash
  kubectl -n storage exec deploy/minio -- mc tree -d 3 local/gharchive-raw
  kubectl -n storage exec deploy/minio -- mc ls local/gharchive-raw/year=2025/month=03/day=12/
  ```
- **Kết quả đúng:** cây `year=2025` → `month=03` → `day=03` … `day=23`; ngày 12 có 24 file `2025-03-12-0.json.gz` … `2025-03-12-23.json.gz`, mỗi file 84–146 MiB.
- **Điền vào:** 3.2.

### S08. Downloader chạy lại không tải trùng
- **Chạy ở:** Ubuntu. Job chỉ kiểm tra file đã có rồi bỏ qua, **không ghi đè** object nào trong raw.
- **Lệnh:**
  ```bash
  kubectl -n orchestration delete job download-2025-03 --ignore-not-found
  kubectl apply -f ingestion/k8s/download-2025-03.yaml
  kubectl -n orchestration wait --for=condition=complete job/download-2025-03 --timeout=600s
  kubectl -n orchestration logs job/download-2025-03 | tail -5
  ```
- **Kết quả đúng:** các dòng cuối có trạng thái `skipped`; dòng `SUMMARY {'skipped': 504} downloaded=0.00 GiB in …s` (khoảng 44–163 s, tuỳ lần).
- **Điền vào:** 3.2 (tải tự động, idempotent, raw bất biến).

---

## 4. Dữ liệu bán cấu trúc và thiết kế lưu trữ (mục 4)

### S09. Một event JSON thô
- **Chạy ở:** Ubuntu (cần Internet; chỉ đọc dòng đầu của một file giờ).
- **Lệnh:** `curl -s https://data.gharchive.org/2025-03-12-15.json.gz | gunzip | head -n 1 | python3 -m json.tool | head -60`
- **Kết quả đúng:** một object JSON có các field `id`, `type`, `actor {…}`, `repo {…}`, `payload {…}` lồng nhau, `public`, `created_at`. Có thể thấy dòng `gzip: stdout: Broken pipe`, đó là bình thường khi chỉ đọc dòng đầu.
- **Điền vào:** 4.1.

### S10. Hồ sơ schema trên toàn bộ dữ liệu
- **Chạy ở:** Ubuntu, Trino bật. Mất khoảng 2–3 phút.
- **Lệnh:** `trino < scripts/schema_profile.sql | tee /tmp/schema_profile.txt | head -45`
- **Kết quả đúng:** bảng đầu là tỷ lệ null của phong bì trên 117.726.695 dòng bronze: mọi cột 0 trừ `org` khoảng 76,42 %; bảng thứ hai liệt kê 15 loại event, PushEvent 64,79 %. Đối chiếu `docs/data/schema_profile_2025-03.txt`.
- **Điền vào:** 4.1. Muốn chụp thêm các phần sau (null của từng bảng typed, giá trị của `action`): `less /tmp/schema_profile.txt`, cuộn tới phần cần chụp.

### S11. Các bảng Iceberg
- **Chạy ở:** Ubuntu, Trino bật.
- **Lệnh:**
  ```bash
  trino --execute "SHOW TABLES FROM lake.bronze"
  trino --execute "SHOW TABLES FROM lake.silver"
  trino --execute "SHOW TABLES FROM lake.gold"
  ```
- **Kết quả đúng:** bronze: `gh_events`, `quarantine`. silver: `events` và 6 bảng `push_events`, `pull_request_events`, `issues_events`, `issue_comment_events`, `fork_events`, `watch_events`. gold: `daily_summary`, `event_type_hourly`, `repo_daily_activity`, `repo_growth_daily`, `issue_response`, `community_metric`.
- **Điền vào:** 4.2.

### S12. DDL của bronze và silver
- **Chạy ở:** Ubuntu, Trino bật.
- **Lệnh:**
  ```bash
  trino --execute "SHOW CREATE TABLE lake.bronze.gh_events"
  trino --execute "SHOW CREATE TABLE lake.silver.events"
  ```
- **Kết quả đúng:** bronze có cột `payload varchar` và `partitioning = ARRAY['source_date']`; silver không có `payload`, có `is_bot`, `event_date`, partition theo ngày của `created_at` (`day(created_at)`). Cả hai `format = 'PARQUET'`.
- **Điền vào:** 4.2.

### S13. Bảng riêng theo loại event
- **Chạy ở:** Ubuntu, Trino bật.
- **Lệnh:** `trino --execute "DESCRIBE lake.silver.pull_request_events"`
- **Kết quả đúng:** 8 cột chung (`event_id`, `created_at`, `event_date`, `actor_id`, `actor_login`, `is_bot`, `repo_id`, `repo_name`) rồi các cột riêng của PR đã có kiểu rõ ràng: `action`, `pr_number`, `pr_id`, `pr_state`, `merged` (boolean), `merged_at` (timestamp), `additions`, `deletions`, `changed_files`, …
- **Điền vào:** 4.3 (chiến lược trường chung + trường riêng).

### S14. Snapshot Iceberg: mỗi lần ghi là một commit
- **Chạy ở:** Ubuntu, Trino bật.
- **Lệnh:**
  ```bash
  trino --execute "SELECT committed_at, snapshot_id, operation, element_at(summary, 'added-records') AS added, element_at(summary, 'deleted-records') AS deleted FROM lake.silver.\"events\$snapshots\" ORDER BY committed_at DESC LIMIT 10"
  ```
- **Kết quả đúng:** các dòng snapshot với `operation` là `overwrite` (ghi đè partition ngày). Lần chạy lại một ngày đã có dữ liệu có `added` bằng `deleted`, tức thay đúng phần cũ, không sinh trùng. Nên chụp ảnh này **sau S20**: dòng mới nhất là lần chạy lại ngày 2025-03-12, `added` = `deleted` = 6005190. Các dòng ngày 2026-12-01 là lần ghi đầu, `deleted` = NULL (partition còn trống). Dùng `element_at` vì snapshot không có khoá `deleted-records` sẽ làm `summary['deleted-records']` báo lỗi.
- **Điền vào:** 4.4.

---

## 5. Chất lượng dữ liệu (mục 5)

### S15. Khớp số dòng từ raw đến bảng typed
- **Chạy ở:** Ubuntu, Trino bật.
- **Lệnh:** `trino < scripts/check_backfill.sql`
- **Kết quả đúng:** bảng 21 ngày, `quarantine` toàn 0, cột `typed_check` toàn `OK`; dòng tổng `117726695 | 0 | 117726613`; `out_of_day_events` = 0; bảng dung lượng có bronze 494 file 36,92 GB; bảng cuối là 3 job backfill đủ 21 ngày: `silver.typed` 27,7 phút, `silver.events` 6,4 phút, `bronze.load_day` 33,7 phút. Đối chiếu `docs/data/backfill_check_2025-03.txt`. Chụp 2 ảnh nếu không vừa một màn hình.
- **Điền vào:** 5.

### S16. Các kiểm tra chất lượng dữ liệu
- **Chạy ở:** Ubuntu, Trino bật. Mất khoảng 10 phút.
- **Lệnh:** `trino < scripts/data_quality.sql | tee /tmp/dq.txt`
- **Kết quả đúng:** giống `docs/data/data_quality_2025-03.txt`:
  - thiếu actor/repo 0, payload rỗng 390.658 (PublicEvent 390.653, IssueCommentEvent 5);
  - `hour_diff = 0` cho cả 117.726.695 event;
  - trùng theo tuần 41 / 5 / 32 id, `in_2_files`, `diff_created_at`, `diff_payload` đều 0;
  - silver ngày 03-05: 5.874.714 dòng = 5.874.714 id;
  - bot 24,04 % event, 4.829 actor;
  - 15 tài khoản không có `[bot]` hoạt động nhiều nhất, đầu bảng `RayhanZuck` 3.562.784 event;
  - 126.452 repo đổi tên, nhiều nhất 143 tên.
- **Điền vào:** 5. Chụp 2 ảnh: nửa đầu (`head -37 /tmp/dq.txt`) và nửa sau (`tail -29 /tmp/dq.txt`).

---

## 6. Pipeline Spark và phân tích (mục 6)

### S17. Các job Spark đã chạy trên Kubernetes
- **Chạy ở:** Ubuntu.
- **Lệnh:** `kubectl -n processing get sparkapplications`
- **Kết quả đúng:** danh sách job (bronze-0303-0323, silver-0303-0323, typed-0303-0323, gold-build, e1-formats, e4-exec1, e5-fault, …) với STATUS `COMPLETED`. Chụp trước S47 và S61, nếu không danh sách có thêm `e5-shot-fault`, `e5-node-shot-r1`.
- **Điền vào:** 6.1.

### S18. Thời gian từng job (log vận hành)
- **Chạy ở:** Ubuntu, Trino bật.
- **Lệnh:**
  ```bash
  trino --execute "SELECT job, executors, started_at, round(duration_s) AS seconds, rows_in, rows_out, status FROM lake.ops.job_runs WHERE job IN ('bronze.load_day', 'silver.events', 'silver.typed', 'gold.build') ORDER BY started_at"
  ```
- **Kết quả đúng:** các dòng `status = ok`. Ba dòng của backfill 21 ngày (01/12/2026, 4 executor): `bronze.load_day` khoảng 2.021 s, 117.726.695 → 117.726.695 dòng; `silver.events` khoảng 384 s, ra 117.726.613 dòng; `silver.typed` khoảng 1.665 s, ra 96.174.643 dòng. Các dòng khác là lần chạy thử một ngày 2025-03-12 và gold. Chụp trước S20 (S20 thêm một dòng `silver.events` mới).
- **Điền vào:** 6.1.

### S19. Spark History Server: danh sách ứng dụng
- **Chạy ở:** trình duyệt, cần port-forward History Server.
- **Thao tác:** mở `http://localhost:18080`.
- **Kết quả đúng:** bảng các application đã chạy, có cột App ID, App Name, Duration. App ID của từng job tra ở `experiments/results/spark_app_ids.txt`.
- **Điền vào:** 6.1 (giám sát).

### S20. Pipeline chạy trên nhiều pod (chạy lại silver của một ngày)
- **Chạy ở:** 2 cửa sổ Ubuntu. Job này ghi đè đúng ngày 2025-03-12 của `silver.events` bằng chính dữ liệu đó, kết quả không đổi. Mất khoảng 1 phút.
- **Lệnh:** cửa sổ 1:
  ```bash
  kubectl -n processing get pods -o wide -w
  ```
  `-o wide` thêm cột `NODE`, cho thấy các executor nằm trên nhiều node khác nhau (`k3d-gh-agent-0/1/2`, `k3d-gh-server-0`).
  cửa sổ 2:
  ```bash
  kubectl -n serving scale deploy/trino-coordinator --replicas=0
  bash scripts/submit.sh silver-0312 4 jobs/silver/events.py --start 2025-03-12
  ```
- **Kết quả đúng:** cửa sổ 1 hiện pod `silver-0312-driver` và 4 pod executor (tên có `exec-1` … `exec-4`) chuyển sang `Running` rồi `Completed`/bị xoá. Cửa sổ 2 in `STATE=COMPLETED` và dòng `RESULT job=silver.events … rows_out=6005190`. Chụp cửa sổ 1 lúc cả 5 pod đang `Running` (thấy rõ cột `NODE`), và cửa sổ 2 lúc xong.
- **Sau đó:** bật lại Trino rồi kiểm tra số dòng không đổi:
  ```bash
  kubectl -n serving scale deploy/trino-coordinator --replicas=1
  kubectl -n serving rollout status deploy/trino-coordinator
  trino < scripts/check_day.sql
  ```
  Đúng: bronze 6.005.191, silver 6.005.190, mọi loại `OK`. Chụp thêm ảnh này cho 4.4 (chạy lại an toàn).
- **Điền vào:** 6.1 và 4.4.

### S21. Job bronze 21 ngày trên History Server
- **Chạy ở:** trình duyệt.
- **Thao tác:** mở `http://localhost:18080/history/spark-3b1ef5b576d1408db446cff7483eaa9c/jobs/` (app `bronze-0303-0323`), rồi tab **Executors**.
- **Kết quả đúng:** đầu trang Jobs có Total Uptime khoảng 34 phút, danh sách job đều Succeeded; tab Executors có driver và 4 executor.
- **Điền vào:** 6.1.

### Phân tích A1–A9 (S22–S31)

Mỗi ảnh: chạy ở Ubuntu, Trino bật, lệnh dạng `time trino < jobs/analytics/<file>.sql`. Chụp kết quả và dòng `real` của `time` ở cuối. Thời gian lần chạy đầu có thể lâu hơn số trong báo cáo (dữ liệu chưa nằm trong cache); chạy lại lần 2 rồi chụp. Kết quả đúng so với file cùng tên trong `jobs/analytics/results/`.

| # | Lệnh | Kết quả đúng (đầu bảng) | Điền vào |
|---|---|---|---|
| S22 | `time trino < jobs/analytics/a01_volume_by_type.sql` | Theo tuần; tuần 2025-03-03: ALL 39.099.563 event, 3.956.191 repo hoạt động; PushEvent 64,98 %. Thời gian khoảng 22 s | 6.2 A1 |
| S23 | `time trino < jobs/analytics/a02_unique_contributors.sql` | Theo ngày: 03-03 có 791.731 actor, 1.989 bot, cột `actors_approx` gần bằng `actors`. Khoảng 25 s | 6.2 A2 |
| S24 | `time trino < jobs/analytics/a03_pr_outcomes.sql` | 3 tuần; tuần đầu 1.277.650 PR mở, tỷ lệ merge 74,8 % | 6.2 A3 |
| S25 | `time trino < jobs/analytics/a04_growth_trajectory.sql > /tmp/a04.txt`, rồi `tail -1 /tmp/a04.txt`, `head -2 /tmp/a04.txt; grep 2025-03-23 /tmp/a04.txt`, `grep OpenManus /tmp/a04.txt \| head -3` (kết quả 195 dòng, không vừa 1 ảnh) | `(195 rows)`; 10 dòng ngày 23/03 là sao cộng dồn cuối kỳ (OpenManus 36040 … ai-hedge-fund 9256); OpenManus 06/03 có 66 sao, 07/03 có 9986 | 6.2 A4 |
| S26 | `time trino < jobs/analytics/a05_contributor_concentration.sql` | 4 nhóm theo số contributor (20-49 … 500+), Gini trung vị 0,655 → 0,763. Trung vị dùng `approx_percentile` nên có thể lệch ở chữ số thứ 3 (ví dụ 0,653) | 6.2 A5 |
| S27 | `time trino < jobs/analytics/a06_issue_pr_relation.sql` | 1.163.267 issue mở, 3.870.888 PR mở, 3,33 PR mỗi issue | 6.2 A6 |
| S28 | `time trino < jobs/analytics/a07_time_distribution.sql` | Ma trận giờ UTC × thứ; cột `weekend_vs_weekday` nhỏ hơn 1 | 6.2 A7 |
| S29 | `time trino < jobs/analytics/a08_fast_growing_repos.sql` | Đầu bảng `suitenumerique/docs`, 2025-03-16, z = 541,3 | 6.2 A8 |
| S30 | `time trino < jobs/analytics/a08b_emerging_repos.sql` | Đầu bảng `microsoft/typescript-go` và `openai/openai-agents-python`, cùng 2025-03-11 | 6.2 A8 |
| S63 | `time trino < jobs/analytics/a08c_growth_by_signal.sql` rồi `trino < jobs/analytics/a08d_contributor_examples.sql` | 2 ảnh. A8c (khoảng 18–20 s): 2 danh sách 15 dòng. `contributors` đứng đầu là `session-foundation/session-desktop` (z = 140,1); `stargazers` đứng đầu là `suitenumerique/docs` (z = 911,3). A8d: `csuet/AdvProg_AY2425` có 69 người mở PR, `Flowseal/zapret-discord-youtube` có 319 người bình luận issue | 6.2 A8 |
| S31 | `time trino < jobs/analytics/a09_community_metric.sql` rồi `trino < jobs/analytics/a09b_community_examples.sql` | IRR72 gộp 0,427 trên 172.333 issue; trung vị 0,45 trên 5.231 repo; 12.499 repo bị loại có IRR72 0,062. A9b có `langgenius/dify` 0,7024 | 6.2 A9 |

### S32. Bằng chứng các truy vấn quét dữ liệu lớn
- **Chạy ở:** Ubuntu, Trino bật.
- **Lệnh:**
  ```bash
  { echo "EXPLAIN ANALYZE"; grep -v '^--' jobs/analytics/a02_unique_contributors.sql | sed 's/;[[:space:]]*$//'; } | trino | grep -E "Input: [0-9]+ rows.*Physical input"
  cat jobs/analytics/results/scan_summary.txt
  ```
- **Kết quả đúng:** dòng đầu có `Input: 117726613 rows` và `Physical input` khoảng 269 MB. `scan_summary.txt`: 7 truy vấn A1, A2, A3, A5, A5b, A7, A8c đọc `silver.events` 117726613 rows.
- **Điền vào:** 6.2 (yêu cầu ≥ 5 truy vấn quét dữ liệu lớn).

---

## 7. Dashboard (mục 7)

Cần port-forward Superset. Đăng nhập `admin`, mật khẩu là `SUPERSET_ADMIN_PASSWORD` trong `.env` (tự xem, không chụp).

### S33. Trang Tổng quan
- **Thao tác:** mở `http://localhost:8088/superset/dashboard/gh-overview/`, chờ mọi biểu đồ tải xong, chụp cả trang.
- **Kết quả đúng:** 3 ô số (117.7M event, khoảng 24 % event của bot, khoảng 993k repo/ngày), 2 biểu đồ đường theo ngày, cột theo loại event (PushEvent dài nhất), cột theo giờ, đường theo giờ của từng loại.
- **Điền vào:** 7.

### S34. Trang Repo tăng nhanh & cộng đồng
- **Thao tác:** mở `http://localhost:8088/superset/dashboard/gh-growth/`, chụp cả trang (cuộn và chụp 2 lần nếu dài).
- **Kết quả đúng:** ô số 5.231 repo, IRR72 42,7 %, 1.903 repo có ngày z ≥ 10; bảng đầu là `suitenumerique/docs` (z 541,3); 8 đường quỹ đạo có đỉnh nhọn; cột phân bố IRR72.
- **Điền vào:** 7; có thể dùng lại ở 6.2 (A8, A9).

### S35. Thời gian tải biểu đồ
- **Chạy ở:** Ubuntu, gốc repo, đang giữ port-forward Superset.
- **Lệnh:** `python3 dashboards/check_dashboards.py`
- **Kết quả đúng:** 15 dòng biểu đồ, mỗi dòng `seconds` dưới 1; dòng cuối `SQL Lab on silver: rows=15`. Đối chiếu `dashboards/check_dashboards.txt`. Chạy 2 lần, chụp lần 2 (lần đầu biểu đồ đầu tiên có thể mất gần 2 s vì cache còn trống).
- **Điền vào:** 7.

---

## 8. Thí nghiệm (mục 8)

Biểu đồ (SVG) mở bằng trình duyệt. Trong PowerShell ở gốc repo, ví dụ: `start experiments\figures\e1_sizes.svg`. Nếu chưa có file, tạo lại: `python experiments/plot_results.py`.

Các bảng số chụp từ file CSV có sẵn, vì chạy lại thí nghiệm sẽ ghi đè kết quả đã dùng trong báo cáo. Lệnh in CSV thành cột (Ubuntu): `column -s, -t < <file>.csv`.

History Server: mở `http://localhost:18080/history/<App ID>/jobs/`, App ID tra trong `experiments/results/spark_app_ids.txt`. Mọi job E2–E6 đều tên `scale-query` trong History Server, nên phải phân biệt bằng App ID.

### 8.1 E1: JSON thô vs Parquet vs Iceberg

| # | Lệnh / thao tác | Kết quả đúng | Điền vào |
|---|---|---|---|
| S36 | Mở `experiments/figures/e1_sizes.svg` | 4 cột: json_gz 5,77 GiB, parquet_snappy 8,64, parquet_zstd 3,94, iceberg_zstd 3,93 | 8.1 dung lượng |
| S37 | Mở `experiments/figures/e1_query_times.svg` | JSON cao vượt ở mọi truy vấn (khoảng 23–107 s); 3 định dạng cột dưới 2,1 s trừ `scan_all` | 8.1 latency |
| S38 | `column -s, -t < experiments/results/e1_read.csv \| grep -E "query\|scan_all"` | json_gz đọc 5,77 GiB, parquet_snappy 8,48, iceberg_zstd 3,82; JSON chậm nhất | 8.1 throughput |

### 8.2 E2: quy mô dữ liệu

| # | Lệnh / thao tác | Kết quả đúng | Điền vào |
|---|---|---|---|
| S39 | `column -s, -t < experiments/results/e2.csv` | 9 dòng (d2, d9, d21 × 3 lần); checksum giống nhau trong mỗi cỡ | 8.2 |
| S40 | Mở `experiments/figures/e2_data_scale.svg` | Trung vị 4,91 / 10,96 / 27,61 s theo 11,7M / 51,0M / 117,7M event | 8.2 |

### 8.3 E3: partitioning

| # | Lệnh / thao tác | Kết quả đúng | Điền vào |
|---|---|---|---|
| S41 | Ubuntu, Trino bật: `trino --execute "SELECT count(*) AS files, round(avg(file_size_in_bytes)/1e6,1) AS avg_mb, round(min(file_size_in_bytes)/1e3,1) AS min_kb, round(max(file_size_in_bytes)/1e6,1) AS max_mb FROM lake.exp.\"e3_l3_days_type\$files\""` (đổi tên bảng thành `e3_l1_days`, `e3_l2_month_bucket` để có 3 ảnh, hoặc chụp `cat experiments/results/e3_files.txt`) | L1: 7 file, khoảng 100 MB/file. L2: 16 file, 44–48 MB. L3: 105 file, nhỏ nhất 82 KB, lớn nhất 67,6 MB | 8.3 file nhỏ, lệch kích thước |
| S42 | Ubuntu, Trino bật: `echo "EXPLAIN ANALYZE SELECT event_type, count(*) FROM lake.exp.e3_l2_month_bucket WHERE repo_id = 41881900 GROUP BY 1" \| trino \| grep -E "Physical input"`, rồi lặp lại với `e3_l3_days_type` và `e3_l1_days` | L2: `Splits: 1`, Input 2.210.045 rows, Physical input khoảng 3,6 MB. L3: 105 splits, khoảng 116 MB. L1: 7 splits, khoảng 29,5 MB | 8.3 pruning |
| S43 | Mở `experiments/figures/e3_bytes_read.svg` | Mỗi layout thắng ở đúng kiểu truy vấn khớp partition của nó | 8.3 |

S41, S42 đọc bảng `lake.exp.e3_*`; chụp trước khi các bảng này bị dọn.

### 8.4 E4: scale-out

| # | Lệnh / thao tác | Kết quả đúng | Điền vào |
|---|---|---|---|
| S44 | `column -s, -t < experiments/results/e4.csv` | 9 dòng (1, 2, 4 executor × 3 lần), cùng 30.441 dòng và checksum `-124742530850` | 8.4 |
| S45 | Mở `experiments/figures/e4_speedup.svg` | Speedup 1,63 (2 executor) và 2,32 (4 executor), dưới đường lý tưởng | 8.4 |
| S46 (3 ảnh: S46_1, S46_2, S46_3) | History Server, app `e4-exec1`, `e4-exec2`, `e4-exec4` (App ID trong `spark_app_ids.txt`), tab **Executors** | Driver và đúng 1, 2, 4 executor, mỗi executor 1 core. Có thể chụp thêm tab **Stages** của `e4-exec4`: stage quét có 30 task, các stage sau 4–5 task | 8.4 |
| S60 (3 ảnh) | S60_1: History Server app `e4b-exec4` tab **Stages**. S60_2: `column -s, -t < experiments/results/e4b.csv`. S60_3: mở `experiments/figures/e4b_speedup.svg` | S60_1: 3 stage `createOrReplace`, mỗi stage `24/24` task (một task một file giờ). S60_2: 9 dòng; trung vị 325,92 / 191,82 / 105,17 s; cùng 6.005.191 dòng và checksum `-2249939427905`. S60_3: 1,70 và 3,10. Không chạy lại `run_e4b.sh` khi chụp (khoảng 40 phút, ghi đè `e4b.csv`) | 8.4 E4b |

### 8.5 E5: kill executor

### S47. Kill executor trực tiếp (2 ảnh, chạy mới, không ghi đè kết quả cũ)
- **Chạy ở:** 1 cửa sổ Ubuntu. Mất khoảng 4 phút. Biến `OUT=e5_shot` cho kết quả ra file riêng `experiments/results/e5_shot*`, không đụng tới `e5.csv`.
- **Lệnh:** `OUT=e5_shot bash experiments/run_e5.sh` (tự tắt Trino). Không chụp lúc đang chạy; chạy xong mới chụp bằng các lệnh xem lại (chi tiết: `docs/screenshots-lo-trinh.md`, bước 5.3).
- **S47_1:** `column -s, -t` hai file `e5_shot_kills.csv`, `e5_shot.csv`, checksum mốc của E4 và `grep executor_ experiments/results/e5_shot_stages.txt`. Đúng: 3 pod `exec-1/2/3` bị kill, pod thay thế `exec-5/6/7` chạy sau khoảng 4–16 s; 3 dòng `fault` cùng checksum `-124742530850` bằng checksum mốc; Spark ghi `executor_removed` 1, 2, 3 và `executor_added` 5, 6, 7.
- **S47_2:** `kubectl -n processing get events --field-selector involvedObject.name=e5-shot-fault --sort-by=.lastTimestamp -o custom-columns=TIME:.lastTimestamp,REASON:.reason,MESSAGE:.message` (trong vòng 1 giờ sau khi chạy). Đúng: `exec-5/6/7` `Pending` → `Running` sau mỗi lần kill; cuối cùng chỉ `exec-4/5/6/7` `SparkExecutorCompleted`.
- **Sau đó:** xoá file tạm `rm experiments/results/e5_shot*` (không commit) và `kubectl -n processing delete sparkapplication e5-shot-fault`, bật lại Trino.
- **Điền vào:** 8.5.

| # | Lệnh / thao tác | Kết quả đúng | Điền vào |
|---|---|---|---|
| S48 | `column -s, -t < experiments/results/e5.csv; column -s, -t < experiments/results/e5_tuned.csv` | `e5`: 67,68 / 96,01 / 92,95 s; `e5_tuned`: 21,40 / 30,90 / 13,07 s; mọi dòng checksum `-124742530850` | 8.5 |
| S49 | `cat experiments/results/e5_timeline.txt` | 3 dòng `run=… kill_executor=… detect_delay=…` (45,7 s, 8,5 s, 5,1 s) và các dòng `failed_task` với `ExecutorLostFailure`, `FetchFailed … ExecutorDeadException` | 8.5 |
| S50 | Mở `experiments/figures/e5_recovery.svg` | 3 cấu hình mặc định / poll 5 s / poll 5 s + timeout 10 s so với mốc 9,49 s | 8.5 |
| S51 | History Server, app `e5-fault`, tab **Jobs**, bật *Event Timeline* | Mốc executor 1, 2, 3 bị gỡ (Removed) và executor 5, 6, 7 được thêm (Added) | 8.5 |
| S52 | Cùng app, tab **Stages** | Stage 20, 21, 36, 37 xuất hiện thêm với attempt 1 (chạy lại) | 8.5 |
| S53 | Cùng app, bấm stage 21 (attempt 0), cuộn tới bảng Tasks | Task có lỗi `ExecutorLostFailure` và `FetchFailed … ExecutorDeadException` | 8.5 |
| S54 | Cùng app, tab **Executors**, bật hiện executor đã chết | Executor 1, 2, 3 `Dead`; 5, 6, 7 `Active` | 8.5 |

### S61. E5b: tắt hẳn một node (2 ảnh, chạy mới, không ghi đè kết quả cũ)
- **Chạy ở:** 1 cửa sổ Ubuntu. Mất khoảng 4–9 phút. `OUT=e5_node_shot RUNS=1` chỉ chạy 1 lần và ghi ra file riêng `experiments/results/e5_node_shot*`.
- **Lệnh:** `OUT=e5_node_shot RUNS=1 bash experiments/run_e5_node.sh`. Chạy xong mới chụp (chi tiết: `docs/screenshots-lo-trinh.md`, bước 5.4).
- **S61_1:** `column -s, -t` hai file `e5_node_shot_kills.csv`, `e5_node_shot.csv` và checksum mốc của E4. Đúng: `executors_on_node` = 1 hoặc 2 (ngẫu nhiên; ba lần đo chính thức đều là 2), `node_notready_after_s` khoảng 30–40, `replacement_running_after_s` = `none`, `COMPLETED`; 2 dòng `node_fault`, lần 2 lâu hơn hẳn lần 1 (khoảng 380–410 s khi có 2 executor trên node, 136 s ở lần thử có 1 executor), checksum `-124742530850` bằng mốc.
- **S61_2:** `kubectl get events --field-selector involvedObject.name=k3d-gh-agent-1 --sort-by=.lastTimestamp` và `kubectl get nodes`. Đúng: `NodeNotSchedulable`, `NodeSchedulable`, `NodeNotReady`, rồi các dòng node khởi động lại (`Starting`, `NodeReady`…); cả 4 node `Ready`.
- **Ảnh thêm:**
  - S61_3: `cat experiments/results/e5_node_timeline.txt` (kết quả đo chính thức): `executor_removed … heartbeat timed out` ở khoảng 141–146 s, `FetchFailed … ExecutorDeadException`, `never_ended_task`, `replacement executors registered after the kill: 0`.
  - S61_4: biểu đồ `experiments/figures/e5b_node.svg`.
- **Sau đó:** xoá file tạm `rm experiments/results/e5_node_shot*` (không commit) và `kubectl -n processing delete sparkapplication e5-node-shot-r1`, rồi bật lại Trino.
- **Điền vào:** 8.5 E5b.

### 8.6 E6: execution plan

| # | Lệnh / thao tác | Kết quả đúng | Điền vào |
|---|---|---|---|
| S55 (2 ảnh) | History Server, app `e6-base`, tab **SQL / DataFrame**, query 12 (lần chạy 3). Query 12 là truy vấn con của query 11 nên không có dòng riêng: ở dòng ID 11, cột **Sub Execution IDs**, bấm số 12 (hoặc mở `…/SQL/execution/?id=12`). Sơ đồ cao khoảng 5.000 px nên chụp 2 ảnh (cách chụp: `docs/screenshots-lo-trinh.md`, chú thích dưới bảng S55–S58) | S55_1: đoạn sơ đồ ở zoom 67%, `HashAggregate` → `Exchange` → `AQEShuffleRead` (chỗ cắt stage). S55_2: bấm **Details** dưới sơ đồ, cây `== Final Plan ==` có 3 `Exchange`, 3 `AQEShuffleRead`, `AppendData` (ghi Iceberg) | 8.6 |
| S56 | Cùng app, tab **Stages**, bấm stage 34, phần *Summary Metrics* | Duration Median và Max gần bằng nhau (không skew) | 8.6 |
| S57 | `grep -n -A3 "^([0-9]*) Exchange" experiments/results/e6_base_final_plan.txt \| head -14` (file có cả Final Plan và Initial Plan; 14 dòng đầu thuộc Final Plan) | 3 Exchange (5), (10), (15) với khoá `event_date, repo_id, …` / `event_date, repo_id` / `repo_id` | 8.6 |
| S58 (2 ảnh) | History Server, app `e6-prefilter`, tab **SQL / DataFrame**, query 12 (cách mở và cách chụp như S55) | S58_1: chỗ `BroadcastExchange` và `AQEShuffleRead` cùng đi vào `BroadcastHashJoin`. S58_2: **Details**, cây `== Final Plan ==` có `BroadcastHashJoin LeftSemi BuildRight` và **hai** `BatchScan lake.silver.events` | 8.6 |
| S59 | Mở `experiments/figures/e6_variants.svg` | base 9,06 s, prefilter 13,58 s | 8.6 |

### 8.7 Trino 1 pod và 2 worker

### S62. Trino có 2 worker trên 2 node
- **Chụp 2 ảnh** (chi tiết: `docs/screenshots-lo-trinh.md`, bước 5.5): S62_1 = `kubectl -n serving get pods -o wide` và `system.runtime.nodes`; S62_2 = `trino_workers.csv` và Fragment 4 của `trino_workers_a02.explain.txt`.
- **Chạy ở:** Ubuntu, Spark không chạy. Khoảng 5 phút. Chỉ đổi cấu hình rồi trả về; không chạy `run_trino_workers.sh`, vì script này ghi thêm dòng vào `trino_workers.csv`.
- **Lệnh:**
  ```bash
  helm upgrade trino trino/trino --version 1.40.0 -n serving -f infra/trino/values.yaml -f infra/trino/values-workers.yaml --wait
  kubectl -n serving get pods -o wide
  echo "SELECT node_id, coordinator, state FROM system.runtime.nodes" | trino
  column -s, -t < experiments/results/trino_workers.csv
  helm upgrade trino trino/trino --version 1.40.0 -n serving -f infra/trino/values.yaml --wait
  ```
- **Kết quả đúng:**
  - Pod `trino-coordinator` và 2 pod `trino-worker` nằm trên 3 node khác nhau.
  - `system.runtime.nodes` có 3 dòng, 1 dòng `coordinator = true`, cả 3 `active`.
  - CSV có 24 dòng `ok`; trung vị A2: 19,9 s (single) và 20,5 s (workers).
  - Lệnh cuối trả Trino về 1 pod.
- **Ảnh thêm:** `grep -A2 "Fragment 4" experiments/results/trino_workers_a02.explain.txt | cut -c1-150`: `Input: 117726613 rows`, `per task: avg.: 58863306.50`, `Tasks count: 2`.
- **Điền vào:** 8.7.

---

## 9. Sau khi chụp

- Kiểm tra đủ S01–S63 trong `docs/screenshots/` (S04, phần thêm của S10 và ảnh `check_day` của S20 là tuỳ chọn).
- Xoá file tạm: `rm -f experiments/results/e5_shot* experiments/results/e5_node_shot*` và `kubectl -n processing delete sparkapplication e5-shot-fault e5-node-shot-r1 --ignore-not-found`.
- Bật lại Trino nếu đã tắt: `kubectl -n serving scale deploy/trino-coordinator --replicas=1`.
- Ghi lại những ảnh có kết quả khác với cột "Kết quả đúng" để kiểm tra và sửa báo cáo nếu cần.
