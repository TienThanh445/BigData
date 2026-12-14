# Đặc tả biến đổi dữ liệu: raw → bronze → silver → gold

Tài liệu này mô tả mỗi tầng lấy dữ liệu từ đâu, giữ cột nào, đổi kiểu và lọc ra sao, cùng các quy tắc để chạy lại không sinh trùng. Code là nguồn chuẩn; mỗi mục ghi rõ file tương ứng. Schema của dữ liệu nguồn: `docs/event-schema.md`. Kết quả kiểm tra chất lượng: `docs/data-quality.md`.

## 1. Luồng tổng thể

```
data.gharchive.org/YYYY-MM-DD-H.json.gz
   │  ingestion/downloader.py (Kubernetes Job)
   ▼
MinIO gharchive-raw/year=Y/month=MM/day=DD/Y-MM-DD-H.json.gz      (raw, bất biến, versioning)
MinIO lakehouse/ops/ingest_manifest/date=D/hour=H.json            (manifest từng file)
   │  jobs/bronze/load_day.py
   ▼
lake.bronze.gh_events  (+ lake.bronze.quarantine)                  trường chung tách cột, payload giữ nguyên chuỗi
   │  jobs/silver/events.py              │  jobs/silver/typed.py
   ▼                                     ▼
lake.silver.events                     lake.silver.{push,pull_request,issues,issue_comment,fork,watch}_events
   │  jobs/gold/build.py
   ▼
lake.gold.*  ──►  Trino  ──►  Superset
```

Mọi bảng là Iceberg 1.6.1 trong catalog JDBC `lake` (Postgres), file Parquet nén zstd trên MinIO. Mỗi lần chạy job Spark ghi một dòng vào `lake.ops.job_runs` (tham số, App ID, số executor, thời gian, số dòng vào/ra).

Thứ tự chạy cho một khoảng ngày (`scripts/backfill.sh <start> <end>`): bronze → silver.events → silver typed, mỗi bước là một Spark application. Gold dựng lại toàn bộ sau backfill: `bash scripts/submit.sh gold-build 4 jobs/gold/build.py`.

## 2. Raw (MinIO `gharchive-raw`)

File: `ingestion/downloader.py`, chạy bằng `ingestion/k8s/download-2025-03.yaml`.

| Quy tắc | Chi tiết |
|---|---|
| Đơn vị | 1 file = 1 giờ UTC. Giờ không đệm số 0 (`2025-03-03-0` … `-23`) |
| Khoá object | `year=YYYY/month=MM/day=DD/YYYY-MM-DD-H.json.gz`. File được tải lên nguyên vẹn, không giải nén, không sửa |
| Kiểm tra khi tải | So kích thước với bản gốc (HTTP HEAD) để phát hiện tải thiếu, tính sha256, giải nén để đếm dòng (đồng thời kiểm tra gzip không hỏng). sha256 và số dòng ghi vào metadata của object |
| Chạy lại | Object đã có và cùng kích thước với bản gốc → `skipped`. Khác kích thước → `conflict` và **không ghi đè**. Lỗi mạng: thử lại 4 lần, có backoff. HTTP 404 → `missing` |
| Manifest | Mỗi giờ một file JSON `lakehouse/ops/ingest_manifest/date=D/hour=H.json`: `date, hour, url, object_key, bytes, sha256, lines, status, error, attempts, seconds, ingested_at`. Giờ bị `skipped` giữ nguyên bản ghi của lần tải đầu |
| Bất biến | Bucket bật versioning; không job nào ghi vào `gharchive-raw` ngoài downloader |

Manifest được giữ dạng file JSON, không nạp thành bảng Iceberg `ops.ingest_manifest` như kế hoạch ban đầu: job bronze đọc thẳng các file này để đối chiếu số dòng (`scripts/check_ingest.sh` cũng vậy).

## 3. Bronze: `lake.bronze.gh_events`

File: `jobs/bronze/load_day.py`. Đơn vị xử lý: 1 ngày raw D (24 file).

1. Đọc 24 file của ngày D dạng text, mỗi dòng là một event.
2. Parse **chỉ các trường chung** bằng `from_json` với schema tường minh. `payload` khai báo là `StringType`, nên JSON con được giữ nguyên văn và không có bước suy luận schema nào.
3. Dòng hợp lệ (có đủ `id`, `type`, `created_at`) ghi vào bronze. Dòng không hợp lệ ghi vào `lake.bronze.quarantine` với lý do.
4. Ghi đè partition `source_date = D` (`overwritePartitions()`), nên chạy lại một ngày không sinh trùng.
5. Đối chiếu: số dòng bronze + quarantine phải bằng tổng `lines` trong manifest của ngày D. Job in `check=OK` hoặc `MISMATCH`.

| Cột | Kiểu | Nguồn trong JSON raw | Quy tắc |
|---|---|---|---|
| `event_id` | bigint | `id` (chuỗi) | ép sang số |
| `event_type` | string | `type` | giữ nguyên |
| `created_at` | timestamp | `created_at` (ISO-8601, UTC) | `to_timestamp`, phiên Spark đặt UTC |
| `actor_id`, `actor_login` | bigint, string | `actor.id`, `actor.login` | bỏ `display_login`, `gravatar_id`, `url`, `avatar_url` |
| `repo_id`, `repo_name` | bigint, string | `repo.id`, `repo.name` | bỏ `repo.url` |
| `org_id`, `org_login` | bigint, string | `org.id`, `org.login` | null khi repo không thuộc tổ chức |
| `public` | boolean | `public` | |
| `payload` | string | `payload` | JSON nguyên văn |
| `source_date` | date | ngày của file raw | cột partition |
| `_source_file` | string | đường dẫn file raw | truy vết |
| `_ingested_at` | timestamp | thời điểm chạy job | truy vết |

Bảng quarantine: `raw_line` (nguyên dòng), `reason` (`unparseable_or_no_id` hoặc `missing_type_or_created_at`), `source_date`, `_source_file`, `_ingested_at`. Mỗi lần chạy lại ngày D, quarantine của D được xoá rồi ghi lại.

Bố cục vật lý:
- Partition theo `source_date` (ngày của file raw), không theo `created_at`. Lý do: ghi đè partition của ngày D không bao giờ xoá được dữ liệu của ngày bên cạnh, kể cả khi một event có `created_at` lệch sang ngày khác.
- `WRITE LOCALLY ORDERED BY event_type, created_at`: trong mỗi file, các dòng cùng loại nằm liền nhau, nên job typed đọc một loại event bỏ qua được row group của các loại khác.
- File mục tiêu 256 MB, `write.distribution-mode=none`.

## 4. Silver chung: `lake.silver.events`

File: `jobs/silver/events.py`. Đơn vị xử lý: ngày D theo `created_at` (UTC).

1. Lấy các dòng bronze có `created_at` thuộc [D, D+1). Vì vậy phải chạy sau khi bronze đã có cả ngày D và D+1.
2. Bỏ dòng trùng theo `event_id` (`dropDuplicates`). Các bản trùng giống hệt nhau, nên giữ bản nào cũng như nhau (xem `docs/data-quality.md`).
3. Bỏ `payload` và các cột truy vết, thêm cột dẫn xuất.
4. Ghi đè partition ngày D.

| Cột | Nguồn | Quy tắc |
|---|---|---|
| `event_id`, `event_type`, `created_at`, `actor_id`, `actor_login`, `repo_id`, `repo_name`, `org_id`, `org_login`, `public` | bronze | giữ nguyên |
| `event_date` | `created_at` | `to_date`, UTC |
| `event_hour` | `created_at` | `hour`, 0–23 UTC |
| `is_bot` | `actor_login` | `true` nếu login kết thúc bằng `[bot]` (vd. `dependabot[bot]`, `github-actions[bot]`) |
| `repo_owner` | `repo_name` | phần trước dấu `/` |

Bố cục: partition `days(created_at)`, `WRITE ORDERED BY repo_id` (phân phối theo khoảng `repo_id` rồi sắp xếp). Nhờ đó min/max `repo_id` của các file Parquet tách rời nhau, và truy vấn lọc một repo bỏ qua được gần hết file (bằng chứng: `experiments/results/e3_explain/one_repo_silver_events.txt`). Đây là bảng hẹp mà mọi phân tích kiểu "đếm" chạy trên đó.

## 5. Silver theo loại event (6 bảng)

File: `jobs/silver/typed.py`, schema payload: `jobs/silver/schemas.py`. Mỗi ngày D, mỗi loại: lọc bronze theo `event_type` → bỏ dòng trùng `event_id` → `from_json(payload, schema)` → chọn cột → ghi đè partition D.

Schema payload viết tay, chỉ khai báo các field mà phân tích dùng. Danh sách field được chọn từ schema suy luận trên **mẫu 1 giờ** (`scripts/print_payload_schemas.py` → `docs/data/payload_schemas_2025-03-12-15.txt`), không bao giờ suy luận trên toàn bộ dữ liệu. `from_json` bỏ qua field không khai báo, nên GitHub thêm field không làm hỏng job, còn field bị bỏ thì chỉ thành null.

Mọi bảng typed lặp lại 8 cột chung `event_id, created_at, event_date, actor_id, actor_login, is_bot, repo_id, repo_name` để phân tích không phải join về `silver.events`. Partition `days(created_at)`.

| Bảng | event_type | Cột riêng ← đường dẫn trong `payload` |
|---|---|---|
| `push_events` | PushEvent | `push_id`, `ref`, `head`, `before`, `size`, `distinct_size` (cùng tên). Không lấy mảng `commits` (nội dung commit, email tác giả) |
| `pull_request_events` | PullRequestEvent | `action`; `pr_number` ← `number`; `pr_id` ← `pull_request.id`; `pr_state` ← `pull_request.state`; `merged`, `draft`; `pr_created_at`, `pr_closed_at`, `merged_at` ← `pull_request.{created_at,closed_at,merged_at}` (chuỗi → timestamp); `additions`, `deletions`, `changed_files`, `commits`; `base_repo_id` ← `pull_request.base.repo.id` |
| `issues_events` | IssuesEvent | `action`; `issue_id`, `issue_number`, `issue_state` ← `issue.{id,number,state}`; `issue_created_at`, `issue_closed_at` (→ timestamp); `comments`; `labels` ← `issue.labels[].name` (mảng struct → `array<string>`) |
| `issue_comment_events` | IssueCommentEvent | `action`; `issue_id`, `issue_number`; `is_pr_comment` = `issue.pull_request IS NOT NULL` (comment nằm trên PR chứ không phải issue); `comment_id` ← `comment.id` |
| `fork_events` | ForkEvent | `forkee_id`, `forkee_full_name` ← `forkee.{id,full_name}` |
| `watch_events` | WatchEvent | `action` (luôn là `started`: WatchEvent thực chất là gắn sao) |

9 loại event còn lại (CreateEvent, DeleteEvent, PullRequestReviewEvent, PullRequestReviewCommentEvent, ReleaseEvent, PublicEvent, MemberEvent, GollumEvent, CommitCommentEvent) chỉ có cột chung trong `silver.events`. Payload của chúng vẫn còn nguyên trong bronze nếu sau này cần.

## 6. Chiến lược "trường chung + trường riêng"

Ba cách đã cân nhắc:

| Cách | Ưu | Nhược |
|---|---|---|
| Một bảng rộng, mọi field của mọi loại là cột | Truy vấn đơn giản | Hàng trăm cột gần như toàn null; schema phình mỗi khi GitHub thêm field |
| **Bảng chung + bảng riêng theo loại (đã chọn)** | Mỗi bảng gọn, cột có kiểu rõ ràng, nén tốt, thống kê min/max dùng được | Phải chọn trước field nào cần; cột chung lặp lại ở bảng riêng |
| Một bảng, payload là chuỗi JSON | Linh hoạt nhất, không mất field nào | Mỗi truy vấn phải parse lại JSON, không lọc được bằng thống kê Parquet |

Nhóm dùng cả hai cách cuối, mỗi cách ở một tầng: bronze giữ payload dạng chuỗi (không mất gì, chạy lại được), silver tách bảng chung và bảng riêng (nhanh cho phân tích). Dung lượng sau backfill 21 ngày (`docs/data/backfill_check_2025-03.txt`):

| Bảng | Số dòng | File | Dung lượng |
|---|---|---|---|
| `bronze.gh_events` | 117.726.695 | 494 | 36,92 GB |
| `silver.events` | 117.726.613 | 105 | 2,23 GB |
| `silver.push_events` | 76.271.061 | 42 | 5,84 GB |
| `silver.pull_request_events` | 7.521.484 | 21 | 0,35 GB |
| `silver.issue_comment_events` | 4.437.285 | 21 | 0,12 GB |
| `silver.issues_events` | 1.944.872 | 21 | 0,07 GB |
| `silver.watch_events` | 4.856.997 | 21 | 0,14 GB |
| `silver.fork_events` | 1.142.944 | 21 | 0,06 GB |

Bỏ payload, `silver.events` chỉ còn khoảng 6 % dung lượng của bronze. `push_events` lớn chủ yếu vì `head` và `before` là SHA dạng chuỗi 40 ký tự, gần như không lặp nên khó nén.

## 7. Gold

File: `jobs/gold/build.py`. Mỗi lần chạy dựng lại toàn bộ bằng `CREATE OR REPLACE TABLE`, nên chạy lại cho cùng kết quả. Thứ tự dựng có ý nghĩa: `repo_growth_daily` đọc `repo_daily_activity`, `community_metric` đọc `issue_response`. Số dòng lấy từ `docs/data/gold_build.txt`.

| Bảng | Mỗi dòng là | Nguồn | Quy tắc chính | Số dòng |
|---|---|---|---|---|
| `daily_summary` | ngày | `silver.events` | `events`, `bot_events`, `active_repos` (repo khác nhau), `actors`, `human_actors` (actor có `is_bot = false`), `bot_actors` | 21 |
| `event_type_hourly` | giờ UTC × loại event | `silver.events` | `hour_ts = date_trunc('HOUR', created_at)`, `dow_sun1` (1 = Chủ nhật), `events`, `bot_events` | 7.560 |
| `repo_daily_activity` | ngày × repo | `silver.events`, `pull_request_events`, `issues_events` | đếm theo loại; `repo_name` = tên mới nhất trong ngày (`max_by`); PR `opened`/`closed`+`merged`/`closed` không merge; issue `opened`/`closed`; `human_actors` | 20.853.404 |
| `repo_growth_daily` | ngày × repo (từ ngày thứ 8, `human_actors` ≥ 10) | `repo_daily_activity` | baseline = 7 ngày trước, ngày không hoạt động tính 0; `z = (x − mean) / (std + 1)` với x = `human_actors`; `is_new` = không hoạt động trong 7 ngày trước | 65.481 |
| `issue_response` | issue do người mở (không phải bot), mở trước ngày cuối − 2 | `issues_events`, `issue_comment_events` | phản hồi đầu tiên = comment trên issue (không phải PR) hoặc đóng issue, bởi một người khác người mở, không phải bot; `responded_72h` | 988.311 |
| `community_metric` | repo có ≥ 10 issue như trên | `issue_response` | `response_rate_72h` (IRR72), `median_hours_responded`, `distinct_openers`, `top_opener_share`; `eligible` = ≥ 5 người mở và không ai mở quá 50 % | 17.730 |

Định nghĩa và lý do chọn metric: `docs/analytics.md` mục A8, A9.

## 8. Chạy lại và tính nhất quán

| Tầng | Đơn vị ghi | Chạy lại thì sao |
|---|---|---|
| Raw | 1 object / giờ | bỏ qua file đã có; không bao giờ ghi đè |
| Bronze | partition `source_date` | ghi đè đúng ngày đó, quarantine của ngày được xoá rồi ghi lại |
| Silver, silver typed | partition ngày `created_at` | ghi đè đúng ngày đó |
| Gold | cả bảng | `CREATE OR REPLACE`, mỗi lần một snapshot mới |

Mỗi lần ghi là một commit Iceberg nguyên tử. Job chết giữa chừng thì bảng vẫn ở snapshot cũ; chạy lại từ ngày lỗi là đủ.

Kiểm tra sau backfill (`scripts/check_backfill.sql`, kết quả `docs/data/backfill_check_2025-03.txt`):
- bronze mỗi ngày bằng số dòng manifest;
- quarantine = 0;
- tổng các bảng typed của mỗi ngày bằng số event 6 loại đó trong `silver.events` (cả 21 ngày `OK`).
