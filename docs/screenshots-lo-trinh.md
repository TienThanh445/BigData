# Lộ trình chụp ảnh từng bước (máy A)

File này là **thứ tự thao tác** để chụp đủ 63 ảnh trong 2 buổi, mỗi bước có lệnh gõ sẵn. "Kết quả đúng" và mục báo cáo của từng ảnh vẫn tra trong [`screenshots.md`](screenshots.md) theo số Sxx.

Quy ước trong file:
- Khối `bash` gõ trong **Ubuntu**; khối `powershell` gõ trong **PowerShell**.
- Dán lệnh vào Ubuntu: chuột phải, hoặc `Ctrl+Shift+V` (không phải `Ctrl+V`).
- Chụp ảnh: `Win+Shift+S` → kéo chọn vùng → bấm vào thông báo hiện ra góc phải → `Ctrl+S` → lưu vào `D:\TLHT(real)\2026.1\BigData\gh-archive-handoff\docs\screenshots\` với tên `Sxx-mo-ta.png` (ví dụ `S01-nodes.png`).
- Kết quả khác cột "Kết quả đúng" trong `screenshots.md`: **đừng chụp**, ghi lại lệnh và kết quả để kiểm tra sau.

---

## Phần 0. Chuẩn bị (mỗi buổi làm lại, khoảng 10–15 phút)

### 0.1. Bật Docker Desktop
Mở Docker Desktop từ menu Start, chờ góc dưới bên trái báo **Engine running** (biểu tượng cá voi ở khay hệ thống hết chuyển động).

### 0.2. Mở các cửa sổ Ubuntu

Dùng **Windows Terminal** để có nhiều tab: mở Windows Terminal → bấm mũi tên ⌄ cạnh dấu `+` → chọn **Ubuntu-24.04**. Mở tổng cộng **4 tab Ubuntu**, đặt tên trong đầu như sau:

| Tab | Dùng để |
|---|---|
| Tab 1 | Gõ lệnh chính, chụp ảnh terminal |
| Tab 2 | Lệnh phụ chạy song song (truy vấn dài, theo dõi pod) |
| Tab 3 | Port-forward History Server (để nguyên) |
| Tab 4 | Port-forward Superset (để nguyên) |

Không có Windows Terminal thì mở **Ubuntu 24.04** từ menu Start nhiều lần, mỗi lần một cửa sổ.

### 0.3. Ở **mọi** tab: vào thư mục repo

```bash
cd "/mnt/d/TLHT(real)/2026.1/BigData/gh-archive-handoff"
```

Ổ D của Windows nằm ở `/mnt/d` trong Ubuntu. Phải có dấu ngoặc kép vì đường dẫn có dấu ngoặc.

### 0.4. Tab 1: kiểm tra cụm

```bash
kubectl get nodes
```

Đúng: 4 dòng `k3d-gh-server-0`, `k3d-gh-agent-0`, `k3d-gh-agent-1`, `k3d-gh-agent-2`, cột STATUS đều `Ready`. Vừa bật Docker thì có thể phải chờ 1–2 phút rồi chạy lại.

Kiểm tra tiếp MinIO và Postgres (nơi lưu dữ liệu và catalog):

```bash
kubectl -n storage get pods
```

Đúng: `minio-…` và `pg-0` đều `1/1 Running`.

**Nếu MinIO `CrashLoopBackOff`** (log báo `Permission denied`), hoặc ở bước 0.6 Trino báo `Cannot check and eventually update SQL schema`: Docker đã bật các node trước khi Ubuntu sẵn sàng, nên MinIO và Postgres không thấy thư mục dữ liệu. Dữ liệu vẫn còn nguyên trên đĩa. Sửa:

```bash
k3d cluster stop gh && k3d cluster start gh
kubectl -n storage rollout restart deploy/minio
kubectl -n storage delete pod pg-0
```

**Nếu sau đó lệnh báo `x509: certificate is valid for …`**: node đổi IP mà chứng chỉ còn cũ. Tạo lại chứng chỉ trên từng node rồi khởi động lại node (server trước, chờ 20 giây rồi tới các agent):

```bash
for n in k3d-gh-server-0 k3d-gh-agent-0 k3d-gh-agent-1 k3d-gh-agent-2; do
  docker exec $n sh -c 'd=/var/lib/rancher/k3s/agent; mkdir -p $d/old-certs; mv $d/serving-kubelet.* $d/old-certs/'
done
docker restart k3d-gh-server-0; sleep 20; docker restart k3d-gh-agent-0 k3d-gh-agent-1 k3d-gh-agent-2
```

(Lệnh `docker` chỉ có trong Ubuntu khi Docker Desktop đang chạy.)

Chờ khoảng 1 phút, kiểm tra lại:

```bash
kubectl get pods -A | grep -v kube-system
bash scripts/check_ingest.sh 2025-03-23
```

Đúng: mọi pod `Running` (hoặc `Completed`), và dòng cuối có `objects=24`.

### 0.5. Tab 1: bật Trino

Trino là máy SQL dùng cho phần lớn ảnh. Bình thường nó bị tắt (scale về 0) để nhường RAM cho Spark.

```bash
kubectl -n serving scale deploy/trino-coordinator --replicas=1
kubectl -n serving rollout status deploy/trino-coordinator
```

Lệnh thứ hai chờ tới khi in `deployment "trino-coordinator" successfully rolled out` (khoảng 1–2 phút). Kiểm tra Trino trả lời được:

```bash
kubectl -n serving exec -i deploy/trino-coordinator -- trino --execute "SELECT 1"
```

Đúng: in ra `"1"`. Nếu báo lỗi kiểu `server is starting` thì chờ thêm 30 giây rồi chạy lại.

### 0.6. Tab 1 và Tab 2: định nghĩa hàm `trino`

Gõ lệnh dài `kubectl -n serving exec -i deploy/trino-coordinator -- trino ...` mỗi lần rất mệt, nên tạo một hàm tắt tên `trino`:

```bash
trino() { kubectl -n serving exec -i deploy/trino-coordinator -- trino --output-format=ALIGNED "$@" 2> >(grep -v -e jline -e 'dumb terminal' >&2); }
```

Lệnh này không in gì. Hàm bỏ dòng cảnh báo vô hại `Unable to create a system terminal`, nhưng vẫn in lỗi thật. Thử:

```bash
trino --execute "SHOW SCHEMAS FROM lake"
```

Đúng: danh sách có `bronze`, `silver`, `gold`, `ops`, `exp`.

Nếu không in gì hoặc báo lỗi `Cannot check and eventually update SQL schema`: quay lại cuối bước 0.4, mục "Nếu MinIO `CrashLoopBackOff`".

Từ đây:
- `trino < file.sql` chạy cả file SQL;
- `trino --execute "câu SQL"` chạy một câu.

Hàm chỉ sống trong tab đã gõ nó. **Mở tab mới, hoặc đóng mở lại tab, thì phải gõ lại dòng định nghĩa.**

### 0.7. Tab 3, 4: mở port-forward cho 2 giao diện web

Port-forward nối một cổng trên Windows vào dịch vụ trong cụm. Mỗi lệnh chạy mãi, **không đóng tab** cho tới khi chụp xong.

Tab 3 (Spark History Server):
```bash
kubectl -n processing port-forward svc/spark-history 18080:18080
```

Tab 4 (Superset):
```bash
kubectl -n serving port-forward svc/superset 8088:8088
```

Đúng: mỗi tab in `Forwarding from 127.0.0.1:<cổng> -> ...` rồi đứng yên. Mở trình duyệt trên Windows thử `http://localhost:18080` và `http://localhost:8088`.

MinIO không cần port-forward: bản MinIO đang dùng (`bitnamilegacy/minio:2025.7.23`) không còn giao diện web Console (cổng 9001 không mở), nên ảnh S07 chụp bằng lệnh `mc` trong terminal.

Nếu một tab in `error ... lost connection` hoặc trang web không mở được nữa: ở tab đó bấm `Ctrl+C`, gõ lại lệnh port-forward.

### 0.8. Tạo thư mục lưu ảnh (một lần)

```bash
mkdir -p docs/screenshots
```

---

## Buổi 1. Trino bật, không chạy Spark (khoảng 1,5–2 giờ)

### Bước 1. Truy vấn chất lượng dữ liệu chạy nền + ảnh cụm và raw

**Tab 2** — chạy trước truy vấn dài nhất (khoảng 10 phút) cho S16, để nó chạy trong lúc làm việc khác. Lệnh không in gì cho tới khi xong, vì kết quả được ghi vào file `/tmp/dq.txt`:
```bash
trino < scripts/data_quality.sql > /tmp/dq.txt
```

**Tab 1** — trong lúc chờ, chụp lần lượt:

S01 — các node:
```bash
kubectl get nodes -o wide
```

S02 — các thành phần đang chạy:
```bash
kubectl get pods -A -o wide | grep -v kube-system
```

S03 — phiên bản Helm:
```bash
helm list -A
```

S04 — tài nguyên node:
```bash
kubectl top nodes
```

S05 — 3 bucket và versioning (job an toàn khi chạy lại, không xoá gì):
```bash
kubectl -n storage delete job minio-init-buckets --ignore-not-found
kubectl apply -f infra/minio/init-buckets-job.yaml
kubectl -n storage wait --for=condition=complete job/minio-init-buckets --timeout=180s
kubectl -n storage logs job/minio-init-buckets
```
Chụp cả log. Dòng `Bucket created successfully` vẫn hiện dù bucket đã có từ trước (lệnh `mc mb --ignore-existing` in như vậy, không tạo lại, không xoá gì); ngày `2026-11-30` ở 3 dòng cuối cho thấy bucket đã có từ lần cài đầu. Dòng cần thấy: `lake/gharchive-raw versioning is enabled`.

S06 — đủ 504 file raw:
```bash
bash scripts/check_ingest.sh 2025-03-03 2025-03-23
```
Đúng (khoảng 50 giây): 21 dòng, mỗi ngày `objects=24`, manifest `ok` (riêng 12/03 là `skipped`); dòng cuối `TOTAL objects=504 raw=50.42 GiB lines=117726695`.

S07 — cấu trúc thư mục raw trên MinIO (lệnh `mc` chạy ngay trong pod MinIO):
```bash
kubectl -n storage exec deploy/minio -- mc tree -d 3 local/gharchive-raw
kubectl -n storage exec deploy/minio -- mc ls local/gharchive-raw/year=2025/month=03/day=12/
```
Đúng: cây `year=2025` → `month=03` → `day=03` … `day=23`; ngày 12 có 24 file `2025-03-12-0.json.gz` … `2025-03-12-23.json.gz`, mỗi file 84–146 MiB. Chụp 1 ảnh có cả 2 lệnh (cây bị dài thì chụp phần đầu).

S08 — tải lại không tải trùng (khoảng 2–3 phút, không ghi đè gì):
```bash
kubectl -n orchestration delete job download-2025-03 --ignore-not-found
kubectl apply -f ingestion/k8s/download-2025-03.yaml
kubectl -n orchestration wait --for=condition=complete job/download-2025-03 --timeout=600s
kubectl -n orchestration logs job/download-2025-03 | tail -5
```

S09 — một event JSON thô (cần Internet; dòng `Broken pipe` là bình thường):
```bash
curl -s https://data.gharchive.org/2025-03-12-15.json.gz | gunzip | head -n 1 | python3 -m json.tool | head -60
```

**Tab 2 xong** (dấu nhắc `$` hiện lại) → chụp S16 thành 2 ảnh, gõ ở Tab 1:
```bash
head -37 /tmp/dq.txt
```
```bash
tail -29 /tmp/dq.txt
```

### Bước 2. Schema và bảng (Tab 1)

S10 — hồ sơ schema (2–3 phút):
```bash
trino < scripts/schema_profile.sql | tee /tmp/schema_profile.txt | head -45
```

S11 — các bảng Iceberg (chụp cả 3 kết quả trong 1 ảnh nếu vừa):
```bash
trino --execute "SHOW TABLES FROM lake.bronze"
trino --execute "SHOW TABLES FROM lake.silver"
trino --execute "SHOW TABLES FROM lake.gold"
```

S12 — DDL bronze và silver:
```bash
trino --execute "SHOW CREATE TABLE lake.bronze.gh_events"
trino --execute "SHOW CREATE TABLE lake.silver.events"
```

S13 — bảng riêng theo loại event:
```bash
trino --execute "DESCRIBE lake.silver.pull_request_events"
```

S15 — khớp số dòng từ raw đến bảng typed (có thể cần 2 ảnh):
```bash
trino < scripts/check_backfill.sql
```
Đúng: 21 ngày đều `OK`, tổng `117726695 | 0 | 117726613`, `out_of_day_events` = 0, bảng cuối là 3 job backfill 21 ngày (`silver.typed` 27,7 phút, `silver.events` 6,4 phút, `bronze.load_day` 33,7 phút).

S18 — thời gian từng job:
```bash
trino --execute "SELECT job, executors, started_at, round(duration_s) AS seconds, rows_in, rows_out, status FROM lake.ops.job_runs WHERE job IN ('bronze.load_day', 'silver.events', 'silver.typed', 'gold.build') ORDER BY started_at"
```

### Bước 3. Phân tích (Tab 1, khoảng 30 phút)

Với **mỗi** truy vấn dưới đây: chạy 1 lần (làm nóng cache), rồi chạy lại **có `time`** và chụp lần 2 (kết quả + dòng `real` ở cuối). Ví dụ với A1:
```bash
trino < jobs/analytics/a01_volume_by_type.sql > /dev/null
time trino < jobs/analytics/a01_volume_by_type.sql
```

| Ảnh | Lệnh chụp (lần 2) |
|---|---|
| S22 | `time trino < jobs/analytics/a01_volume_by_type.sql` |
| S23 | `time trino < jobs/analytics/a02_unique_contributors.sql` |
| S24 | `time trino < jobs/analytics/a03_pr_outcomes.sql` |
| S25 | A4 trả 195 dòng, chụp theo cách riêng (xem (**) bên dưới) |
| S26 | `time trino < jobs/analytics/a05_contributor_concentration.sql` (*) |
| S27 | `time trino < jobs/analytics/a06_issue_pr_relation.sql` |
| S28 | `time trino < jobs/analytics/a07_time_distribution.sql` |
| S29 | `time trino < jobs/analytics/a08_fast_growing_repos.sql` |
| S30 | `time trino < jobs/analytics/a08b_emerging_repos.sql` |
| S63 | A8c (có đo thời gian) kèm A8d (ví dụ minh hoạ), xem (***) bên dưới |
| S31 | A9 (có đo thời gian) kèm A9b (ví dụ minh hoạ), xem (***) bên dưới |

(*) A5 tính trung vị bằng `approx_percentile` (xấp xỉ), nên mỗi lần chạy có thể lệch ở chữ số thứ 3, ví dụ Gini nhóm 20-49 ra 0,653 thay vì 0,655, HHI 0,1682 thay vì 0,167. Đó là bình thường, vẫn chụp được; số trong báo cáo lấy từ `jobs/analytics/results/a05_contributor_concentration.txt`.

(**) S25: A4 trả 195 dòng (10 repo × tối đa 21 ngày), không vừa một ảnh. Vẫn chạy cả truy vấn có `time`, nhưng ghi kết quả ra file rồi chỉ in các dòng báo cáo dùng (vừa 1 ảnh, khoảng 25 dòng):
```bash
time trino < jobs/analytics/a04_growth_trajectory.sql > /tmp/a04.txt
tail -1 /tmp/a04.txt
head -2 /tmp/a04.txt; grep 2025-03-23 /tmp/a04.txt
grep OpenManus /tmp/a04.txt | head -3
```
Đúng: `real` khoảng 2–7 s; `(195 rows)`; 10 dòng ngày 23/03 là tổng sao cuối kỳ của 10 repo (OpenManus `cum_stars` 36040, typescript-go 16367, build-your-own-x 15949, … ai-hedge-fund 9256); 3 dòng OpenManus cho thấy bùng nổ: 06/03 có 66 sao, 07/03 có 9986 sao. Toàn bộ 195 dòng có sẵn ở `jobs/analytics/results/a04_growth_trajectory.txt`.

(***) S63 và S31 vẫn theo đúng thứ tự trên: chạy làm nóng trước, rồi mới chạy có `time`. Khác ở chỗ mỗi ảnh có thêm một truy vấn phụ in ví dụ cụ thể (A8d, A9b). Truy vấn phụ chỉ để minh hoạ nên không cần `time` và không cần làm nóng.

S63 (2 ảnh, vì A8c 30 dòng + A8d 15 dòng không vừa một ảnh):
```bash
trino < jobs/analytics/a08c_growth_by_signal.sql > /dev/null
time trino < jobs/analytics/a08c_growth_by_signal.sql
```
Chụp ảnh 1 (`S63_1`): 2 danh sách 15 dòng và dòng `real` (khoảng 18–20 s). `contributors` đứng đầu là `session-foundation/session-desktop` (z = 140,1), `stargazers` đứng đầu là `suitenumerique/docs` (z = 911,3).
```bash
trino < jobs/analytics/a08d_contributor_examples.sql
```
Chụp ảnh 2 (`S63_2`): 15 dòng; `csuet/AdvProg_AY2425` có 69 người mở PR, `Flowseal/zapret-discord-youtube` có 319 người bình luận issue.

S31 (1 ảnh, khoảng 35 dòng):
```bash
trino < jobs/analytics/a09_community_metric.sql > /dev/null
time trino < jobs/analytics/a09_community_metric.sql
trino < jobs/analytics/a09b_community_examples.sql
```
Chụp cả 2 kết quả và dòng `real` ở giữa (lệnh làm nóng không in gì, có thể để ngoài khung ảnh). A9 có 4 dòng: tỷ lệ issue được phản hồi trong 72 giờ gộp chung là 0,427 (172.333 issue); trung vị theo repo 0,45 (5.231 repo đủ điều kiện); 12.499 repo bị loại (0,062). A9b: 20 repo nhiều issue nhất, ví dụ `langgenius/dify` 0,7024.

Thời gian tham khảo (lần 2, đo 11/12/2026): A1 khoảng 18 s, A2 23 s, A8c 20 s, các truy vấn còn lại 2–7 s.

S32 — bằng chứng truy vấn quét dữ liệu lớn:
```bash
{ echo "EXPLAIN ANALYZE"; grep -v '^--' jobs/analytics/a02_unique_contributors.sql | sed 's/;[[:space:]]*$//'; } | trino | grep -E "Input: [0-9]+ rows.*Physical input"
cat jobs/analytics/results/scan_summary.txt
```

S41 — file của 3 layout E3 (3 ảnh, hoặc 1 ảnh `cat experiments/results/e3_files.txt`):
```bash
trino --execute "SELECT count(*) AS files, round(avg(file_size_in_bytes)/1e6,1) AS avg_mb, round(min(file_size_in_bytes)/1e3,1) AS min_kb, round(max(file_size_in_bytes)/1e6,1) AS max_mb FROM lake.exp.\"e3_l3_days_type\$files\""
```
Lặp lại, thay `e3_l3_days_type` bằng `e3_l1_days`, rồi `e3_l2_month_bucket`.

S42 — pruning của E3 (3 lệnh, chụp chung):
```bash
echo "EXPLAIN ANALYZE SELECT event_type, count(*) FROM lake.exp.e3_l2_month_bucket WHERE repo_id = 41881900 GROUP BY 1" | trino | grep -E "Physical input"
echo "EXPLAIN ANALYZE SELECT event_type, count(*) FROM lake.exp.e3_l3_days_type WHERE repo_id = 41881900 GROUP BY 1" | trino | grep -E "Physical input"
echo "EXPLAIN ANALYZE SELECT event_type, count(*) FROM lake.exp.e3_l1_days WHERE repo_id = 41881900 GROUP BY 1" | trino | grep -E "Physical input"
```

### Bước 4. Dashboard Superset (trình duyệt Windows, khoảng 15 phút)

S33, S34 — dashboard Superset:
1. Mở file `.env` ở gốc repo bằng Notepad, xem `SUPERSET_ADMIN_PASSWORD`. **Đóng Notepad trước khi chụp.**
2. Mở `http://localhost:8088`, đăng nhập `admin`.
3. S33: mở `http://localhost:8088/superset/dashboard/gh-overview/`, chờ mọi biểu đồ tải xong, chụp cả trang.
4. S34: mở `http://localhost:8088/superset/dashboard/gh-growth/`, chụp cả trang (cuộn và chụp 2 lần nếu dài).

Đúng: trang Tổng quan có đúng 8 biểu đồ (hàng 3 ô số, hàng 2 đường theo ngày, hàng cột theo loại và theo giờ, cuối cùng là đường theo giờ của 6 loại event); trang Repo tăng nhanh có 7 biểu đồ, kết thúc ở hàng "Phân bố IRR72" + "Cộng đồng lớn nhất". Nếu dưới cùng còn một hàng lặp lại các biểu đồ nhỏ hơn thì dashboard đang là bản cũ: chạy lại `python3 dashboards/build_dashboards.py` (Tab 4 vẫn port-forward) rồi tải lại trang (F5).

S35 — thời gian tải biểu đồ (Tab 1, Tab 4 vẫn đang port-forward). Chạy **2 lần**, chụp lần 2 (lần đầu biểu đồ đầu tiên có thể mất gần 2 s vì cache còn trống):
```bash
python3 dashboards/check_dashboards.py
```
Đúng: 15 dòng biểu đồ, cột `seconds` dưới 1; các ô số 5231, 0.4267, 1903, 117726613, 0.2404, 993019; dòng cuối `SQL Lab on silver: rows=15`.

**Hết buổi 1.** Có thể để cụm chạy, hoặc tắt Docker Desktop; buổi 2 làm lại Phần 0.

---

## Buổi 2. Chạy Spark, History Server, file có sẵn (khoảng 1,5 giờ)

Làm lại Phần 0 (0.1–0.7). Bước 5 phải đúng thứ tự.

### Bước 5. Các ảnh có chạy Spark

**5.0. S17 — danh sách job Spark** (chụp trước, khi danh sách chưa có các job chạy thử của bước này)
```bash
kubectl -n processing get sparkapplications
```
Đúng: khoảng 31 job (bronze-0303-0323, silver-0303-0323, typed-0303-0323, gold-build, e1-formats, e4-exec1, e5-fault, …), cột STATUS đều `COMPLETED`.

**5.1. S20 — pipeline chạy trên nhiều pod** (khoảng 1 phút, ghi đè ngày 12/03 bằng chính dữ liệu đó, kết quả không đổi)

Tab 1 — tắt Trino để nhường RAM cho Spark, chờ pod Trino tắt hẳn:
```bash
kubectl -n serving scale deploy/trino-coordinator --replicas=0
kubectl -n serving wait --for=delete pod -l app.kubernetes.io/name=trino --timeout=180s
```

Tab 2 — theo dõi pod (để chạy):
```bash
kubectl -n processing get pods -o wide -w
```

Tab 1 — chạy lại silver ngày 12/03:
```bash
bash scripts/submit.sh silver-0312 4 jobs/silver/events.py --start 2025-03-12
```

Job chạy khoảng 1 phút; 4 executor chỉ `Running` khoảng 20–30 giây (từ giây thứ 15 tới 45), nên để sẵn Tab 2 trên màn hình và chụp ngay khi thấy đủ 4 dòng `exec`. Chụp Tab 2 lúc thấy `silver-0312-driver` và 4 pod `silver-events-…-exec-1` … `exec-4` cùng `Running`, cột `NODE` cho thấy chúng nằm trên các node khác nhau. Chụp Tab 1 khi in `STATE=COMPLETED wall_s=…`, dòng `SILVER 2025-03-12 bronze_rows=6005191 silver_rows=6005190 duplicates=1` và `RESULT job=silver.events status=ok … rows_out=6005190`. Xong thì ở Tab 2 bấm `Ctrl+C`.

Lưu ý: job này ghi thêm 1 dòng `silver.events` ngày chạy vào `lake.ops.job_runs`, nên nếu chụp S18 sau bước này thì bảng có 11 dòng thay vì 10.

**5.2. S14 — snapshot Iceberg** (Tab 1)

Bật lại Trino:
```bash
kubectl -n serving scale deploy/trino-coordinator --replicas=1
kubectl -n serving rollout status deploy/trino-coordinator
```
Ảnh phụ (chạy lại an toàn): bronze 6.005.191, silver 6.005.190, mọi loại `OK`:
```bash
trino < scripts/check_day.sql
```
S14:
```bash
trino --execute "SELECT committed_at, snapshot_id, operation, element_at(summary, 'added-records') AS added, element_at(summary, 'deleted-records') AS deleted FROM lake.silver.\"events\$snapshots\" ORDER BY committed_at DESC LIMIT 10"
```
Đúng: dòng mới nhất là lần chạy lại vừa rồi, `overwrite`, `added` = `deleted` = 6005190 (thay đúng phần cũ, không sinh trùng). Các dòng ngày 2026-12-01 là lần ghi đầu của từng ngày, `deleted` = NULL vì lúc đó partition còn trống.

**Từ 5.3 trở đi chỉ dùng Tab 1, không cần theo dõi ở Tab 2.** Mỗi phần đi theo 3 bước giống nhau:
1. **Chạy** một lệnh. Lệnh in nhiều log, nhưng không cần chụp gì lúc đang chạy; chờ tới khi hiện lại dấu nhắc lệnh.
2. **Chụp**: gõ `clear`, chạy các lệnh xem kết quả của ảnh đó (đọc từ file đã lưu hoặc từ sự kiện của Kubernetes), rồi chụp. Mỗi ảnh một lần `clear`.
3. **Kiểm tra** theo phần "Đúng".

Sự kiện (events) của Kubernetes chỉ được giữ khoảng 1 giờ, nên chụp ngay sau khi chạy xong.

**5.3. S47 — kill executor** (khoảng 4 phút; ghi ra file riêng `e5_shot*`, không đụng kết quả cũ)

*Chạy* (script tự tắt Trino nếu Trino còn bật):
```bash
OUT=e5_shot bash experiments/run_e5.sh
```
Script chạy truy vấn của E4 (tuần 03-03→03-09, 4 executor) 3 lần trong cùng một job. Ở mỗi lần, khi truy vấn chạy được khoảng một nửa, script xoá cưỡng bức 1 pod executor, giống pod hoặc máy bị sập, rồi chờ Kubernetes chạy pod thay thế. Cuối cùng script in lại log của driver (dài) và checksum.

*S47_1 — kết quả: pod nào bị kill, job vẫn ra đúng kết quả*
```bash
clear
column -s, -t < experiments/results/e5_shot_kills.csv
column -s, -t < experiments/results/e5_shot.csv
grep "^week,4," experiments/results/e4.csv | cut -d, -f8 | sort -u
grep executor_ experiments/results/e5_shot_stages.txt
```
Đúng:
- Bảng đầu có 3 dòng: pod `…-exec-1`, `-exec-2`, `-exec-3` bị kill, pod thay thế `-exec-5`, `-exec-6`, `-exec-7` chạy sau khoảng 4–16 s (cột `replacement_running_after_s`).
- Bảng thứ hai có 3 dòng `fault 4 …`, checksum `-124742530850`. Cột `seconds` mỗi lần chạy một khác, không cần khớp `e5.csv`.
- Dòng thứ ba là checksum mốc của E4 (4 executor, không lỗi): cùng `-124742530850`, tức kết quả không đổi khi mất executor.
- Các dòng `executor_removed id=1/2/3` và `executor_added id=5/6/7` là phía Spark. Lý do gỡ là "was not found in the cluster at the polling": driver chỉ phát hiện ở lần kiểm tra pod kế tiếp (mặc định 30 s một lần).

*S47_2 — phía Kubernetes: pod mới thay pod bị kill*
```bash
clear
kubectl -n processing get events --field-selector involvedObject.name=e5-shot-fault --sort-by=.lastTimestamp -o custom-columns=TIME:.lastTimestamp,REASON:.reason,MESSAGE:.message
```
Đúng (giờ UTC): đầu tiên 4 executor `exec-1` … `exec-4` chuyển `SparkExecutorPending` rồi `SparkExecutorRunning`. Sau mỗi lần kill có thêm một executor mới (`exec-5`, `exec-6`, `exec-7`) `Pending` rồi `Running`, cách giờ kill trong `killed_at_utc` của S47_1 khoảng 10 giây. Cuối cùng chỉ `exec-4`, `exec-5`, `exec-6`, `exec-7` có `SparkExecutorCompleted`; `exec-1`, `exec-2`, `exec-3` không có, vì đã bị kill. Dòng cuối là `SparkDriverCompleted`. Nếu lệnh không in gì là đã quá 1 giờ: chạy lại lệnh *Chạy*.

**5.4. S61 — tắt hẳn một node** (khoảng 4–9 phút; file riêng `e5_node_shot*`)

*Chạy:*
```bash
OUT=e5_node_shot RUNS=1 bash experiments/run_e5_node.sh
```
Script làm lần lượt:
- `drain` rồi `uncordon` node `k3d-gh-agent-1`, để chuyển các pod khác (CoreDNS, History Server…) sang node khác. Driver được ghim ở `agent-0`, nên trên `agent-1` chỉ còn executor.
- Chạy truy vấn 2 lần trong một job. Lần 1 là mốc, không lỗi.
- Ở lần 2, sau 4 giây script tắt hẳn container của node `agent-1` (`docker kill`, giống máy mất điện) và in danh sách 4 executor kèm node của từng cái.
- Chờ job xong, bật lại node, chờ node `Ready`.

Số executor nằm trên `agent-1` là ngẫu nhiên (1 hoặc 2), nên thời gian lần 2 thay đổi theo: lần thử 11/12/2026 có 1 executor trên node, mất 136 s; ba lần đo chính thức có 2 executor, mất 381–405 s.

*S61_1 — kết quả*
```bash
clear
column -s, -t < experiments/results/e5_node_shot_kills.csv
column -s, -t < experiments/results/e5_node_shot.csv
grep "^week,4," experiments/results/e4.csv | cut -d, -f8 | sort -u
```
Đúng:
- Bảng đầu có 1 dòng: node `k3d-gh-agent-1`, `executors_on_node` = 1 hoặc 2, `node_notready_after_s` khoảng 30–42 (Kubernetes mất chừng đó giây mới đánh dấu node hỏng), `replacement_running_after_s` = `none` (không có executor thay thế), `app_state` = `COMPLETED`.
- Bảng thứ hai có 2 dòng `node_fault 4 1 …` và `node_fault 4 2 …`. Lần 2 lâu hơn hẳn lần 1, checksum cả hai là `-124742530850`, bằng checksum mốc ở dòng cuối.

*S61_2 — phía Kubernetes: node hỏng rồi trở lại*
```bash
clear
kubectl get events --field-selector involvedObject.name=k3d-gh-agent-1 --sort-by=.lastTimestamp
kubectl get nodes
```
Đúng: trong các dòng mới nhất (cột `LAST SEEN` vài phút) có `NodeNotReady` (sau khi tắt node), rồi một loạt dòng khi node khởi động lại (`Starting`, `NodeHasSufficientMemory`, `NodeReady`…; dòng `InvalidDiskCapacity` là cảnh báo bình thường của k3d). Các dòng cũ hơn ở đầu danh sách là lúc bật Docker Desktop đầu buổi, bỏ qua. `kubectl get nodes` có cả 4 node `Ready`. Nếu `agent-1` chưa `Ready`, chờ 1–2 phút rồi chạy lại `kubectl get nodes`.

**5.5. S62 — Trino có 2 worker** (khoảng 5 phút; Spark phải đã xong)

*Chạy* (đổi Trino sang 1 coordinator + 2 worker):
```bash
helm upgrade trino trino/trino --version 1.40.0 -n serving -f infra/trino/values.yaml -f infra/trino/values-workers.yaml --wait
```

*S62_1 — 3 pod Trino trên 3 node*
```bash
clear
kubectl -n serving get pods -o wide
echo "SELECT node_id, coordinator, state FROM system.runtime.nodes" | trino
```
Đúng: 1 pod `trino-coordinator` và 2 pod `trino-worker`, cột `NODE` khác nhau. `system.runtime.nodes` có 3 dòng, 1 dòng `coordinator = true`, cả 3 `active`. Hàm `trino` đã định nghĩa ở 0.6; nếu báo `command not found` thì chạy lại dòng ở 0.6.

*S62_2 — số đo đã lưu: 1 pod so với 2 worker*
```bash
clear
column -s, -t < experiments/results/trino_workers.csv
grep -A2 "Fragment 4" experiments/results/trino_workers_a02.explain.txt | cut -c1-150
```
Đúng: CSV có 24 dòng `ok`. Fragment 4 có `Input: 117726613 rows`, `per task: avg.: 58863306.50` và `Tasks count: 2`, tức 2 worker chia đôi phần quét.

*Trả Trino về 1 pod* (bắt buộc, các bước sau dùng cấu hình này):
```bash
helm upgrade trino trino/trino --version 1.40.0 -n serving -f infra/trino/values.yaml --wait
```

### Bước 6. History Server (trình duyệt, Tab 3 vẫn port-forward; không cần Trino)

Mở từng link, chụp đúng tab ghi trong bảng.

Một số ảnh gồm nhiều phần chụp ở các bước khác nhau, nên tên có hậu tố `_1`, `_2`…: S46_1–S46_3 (bước 6), S60_1 (bước 6) + S60_2, S60_3 (bước 7), S61_1, S61_2 (bước 5.4) + S61_3, S61_4 (bước 7). Lưu đúng tên để không ghi đè lên nhau.

| Ảnh | Link | Tab cần chụp |
|---|---|---|
| S19 | `http://localhost:18080` | Trang danh sách ứng dụng |
| S21 | `http://localhost:18080/history/spark-3b1ef5b576d1408db446cff7483eaa9c/jobs/` (bronze 21 ngày) | Jobs (Total Uptime khoảng 34 phút), rồi Executors |
| S46_1 | `http://localhost:18080/history/spark-b807ae54106e42a6a481faef29547884/executors/` (e4-exec1) | Executors |
| S46_2 | `http://localhost:18080/history/spark-d7447ae41f9f45179ad41db17875dc80/executors/` (e4-exec2) | Executors |
| S46_3 | `http://localhost:18080/history/spark-8d3427a964ed46769c001efbeb9221b4/executors/` (e4-exec4) | Executors (thêm Stages nếu muốn) |
| S60_1 | `http://localhost:18080/history/spark-ad14f5d48c2b4299a6a87f6dd60afcb7/stages/` (e4b-exec4) | Stages: 3 stage `createOrReplace` (3 lần chạy), mỗi stage `24/24` task (một task một file giờ), Input 2.7 GiB, Duration khoảng 1,7–1,9 phút |
| S51 | `http://localhost:18080/history/spark-98679f542d6b44bba3ac3459f5cb7ee2/jobs/` (e5-fault) | Jobs, bấm **Event Timeline**: executor 1, 2, 3 Removed, 5, 6, 7 Added |
| S52 | cùng app, tab **Stages** | Stage 20, 21, 36, 37 có attempt 1 |
| S53 | cùng app, bấm stage 21 (attempt 0), cuộn xuống bảng Tasks | Lỗi `ExecutorLostFailure`, `FetchFailed … ExecutorDeadException` |
| S54 | cùng app, tab **Executors**, bật hiện executor đã chết | Executor 1, 2, 3 `Dead`; 5, 6, 7 `Active` |
| S55 (2 ảnh) | `http://localhost:18080/history/spark-d103cd28e96f4d09b3795cfa1e55a722/SQL/execution/?id=12` (e6-base, query 12; cách chụp: chú thích dưới bảng) | S55_1: một chỗ chia stage, `HashAggregate` → `Exchange` → `AQEShuffleRead`. S55_2: cây `== Final Plan ==` có 3 `Exchange` (5), (10), (15), 3 `AQEShuffleRead`, trên cùng là `AppendData` |
| S56 | cùng app, tab **Stages**, bấm stage 34 | Summary Metrics: Median gần bằng Max |
| S58 (2 ảnh) | `http://localhost:18080/history/spark-7fb9d170e8fd427ebea965fc55ef7bc4/SQL/execution/?id=12` (e6-prefilter, query 12; cách chụp như S55) | S58_1: chỗ hai nhánh nhập lại, `BroadcastExchange` (nhánh phải) và `AQEShuffleRead` (nhánh trái) cùng đi vào `BroadcastHashJoin`. S58_2: cây `== Final Plan ==` có `BroadcastHashJoin LeftSemi BuildRight (41)` và hai nhánh, mỗi nhánh kết thúc ở `BatchScan lake.silver.events` |

Về query 12 của S55, S58: mỗi lần đo, job gửi một lệnh ghi bảng (query 5, 8, 11 cho lần chạy 1, 2, 3); Spark chạy phần đọc + tính toán của lệnh đó thành một truy vấn con (query 6, 9, 12). Trang danh sách SQL gộp truy vấn con vào dòng cha, nên không có dòng 6, 9, 12 riêng: ở dòng ID **11**, cột **Sub Execution IDs** có số **12**, bấm vào đó (hoặc mở thẳng link trong bảng). Trang của query 11 chỉ có khối lệnh ghi, không có sơ đồ DAG cần chụp.

Cách chụp S55, S58: sơ đồ DAG của hai query này rất dài (cao khoảng 5.000 px với S55, 7.500 px với S58) vì mỗi khối in kèm số đo, nên không chụp cả sơ đồ. Chụp 2 ảnh:
- **Ảnh 1 — một đoạn sơ đồ.** Thu nhỏ trang về 67% (`Ctrl` và `-`), cuộn tới đoạn cần chụp, để chuột ra ngoài sơ đồ (rê chuột lên khối sẽ hiện ô chú thích che chữ). S55: đoạn ngay dưới khung xanh `WholeStageCodegen (1)`, gồm `HashAggregate` → `Exchange` → `AQEShuffleRead` → khung `WholeStageCodegen (2)`; đây là chỗ Spark cắt stage để shuffle. S58: cuộn gần cuối sơ đồ, chỗ khối `BroadcastExchange` ở nhánh phải và `AQEShuffleRead` ở nhánh trái cùng đi vào `BroadcastHashJoin`.
- **Ảnh 2 — cả kế hoạch dạng chữ.** Trả trang về 100% (`Ctrl` và `0`), cuộn xuống ngay dưới sơ đồ, bấm **Details**. Phần mở ra bắt đầu bằng `== Physical Plan ==`; chụp từ dòng này tới hết khối `== Final Plan ==` (S55 khoảng 25 dòng, S58 khoảng 50 dòng; nếu không vừa màn hình thì thu nhỏ 80%). Khối `== Initial Plan ==` bên dưới không cần.

### Bước 7. File và biểu đồ có sẵn (không cần cụm, làm lúc nào cũng được)

**Bảng số** — Tab 1 (Ubuntu):

| Ảnh | Lệnh |
|---|---|
| S39 | `column -s, -t < experiments/results/e2.csv` |
| S44 | `column -s, -t < experiments/results/e4.csv` |
| S48 | `column -s, -t < experiments/results/e5.csv; column -s, -t < experiments/results/e5_tuned.csv` |
| S49 | `cat experiments/results/e5_timeline.txt` |
| S57 | `grep -n -A3 "^([0-9]*) Exchange" experiments/results/e6_base_final_plan.txt \| head -14` (file có cả Final Plan và Initial Plan; 14 dòng đầu là 3 Exchange (5), (10), (15) của Final Plan) |
| S60_2 | `column -s, -t < experiments/results/e4b.csv` (9 dòng; trung vị 325,92 / 191,82 / 105,17 s cho 1 / 2 / 4 executor; cùng 6.005.191 dòng, checksum `-2249939427905`) |
| S61_3 | `cat experiments/results/e5_node_timeline.txt` |

(Trong bảng trên, `\|` là dấu `|` — khi gõ chỉ gõ `|`.)

S38 (lệnh có dấu `|`, gõ đúng như sau):
```bash
column -s, -t < experiments/results/e1_read.csv | grep -E "query|scan_all"
```
Đúng: dòng tiêu đề và 12 dòng `scan_all`; `read_gib` của json_gz 5.77, parquet_snappy 8.48, iceberg_zstd 3.82; json_gz chậm nhất (khoảng 103–108 s).

**Biểu đồ** — mở một cửa sổ **PowerShell**, vào repo:
```powershell
cd "D:\TLHT(real)\2026.1\BigData\gh-archive-handoff"
```
rồi mở từng file (mở bằng trình duyệt hoặc trình xem ảnh mặc định), chụp:

| Ảnh | Lệnh |
|---|---|
| S36 | `start experiments\figures\e1_sizes.svg` |
| S37 | `start experiments\figures\e1_query_times.svg` |
| S40 | `start experiments\figures\e2_data_scale.svg` |
| S43 | `start experiments\figures\e3_bytes_read.svg` |
| S45 | `start experiments\figures\e4_speedup.svg` |
| S50 | `start experiments\figures\e5_recovery.svg` |
| S59 | `start experiments\figures\e6_variants.svg` |
| S60_3 | `start experiments\figures\e4b_speedup.svg` |
| S61_4 | `start experiments\figures\e5b_node.svg` |

### Bước 8. Kết thúc (Tab 1)

Xoá file tạm của S47, S61 (không commit các file này):
```bash
rm -f experiments/results/e5_shot* experiments/results/e5_node_shot*
kubectl -n processing delete sparkapplication e5-shot-fault e5-node-shot-r1 --ignore-not-found
```
Bật lại Trino:
```bash
kubectl -n serving scale deploy/trino-coordinator --replicas=1
```
Đếm ảnh (đủ 63 tên S01–S63; S04, ảnh thêm của S10 và ảnh `check_day` là tuỳ chọn):
```bash
ls docs/screenshots | wc -l
ls docs/screenshots
```
Đóng các tab port-forward bằng `Ctrl+C`. Tắt Docker Desktop nếu không dùng nữa.

Sau buổi này mới được dọn `lake.exp.*` và Parquet của E1 (hỏi nhóm trước), vì S41, S42 đọc các bảng đó.
