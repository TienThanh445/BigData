# Thành viên B: Dữ liệu bán cấu trúc, lưu trữ và định dạng

Bảng phân công chung: [README.md](README.md). Tài liệu này là mọi thứ B cần nắm để trình bày và trả lời câu hỏi về mảng của mình.

## 1. Phạm vi

B trả lời 3 câu hỏi của giảng viên:
1. **Dữ liệu GH Archive trông thế nào, lồng nhau ra sao, và nhóm xử lý JSON bán cấu trúc thế nào?** (tiêu chí Xử lý dữ liệu bán cấu trúc, 15 điểm: event schema, bronze, silver, 6 bảng typed)
2. **Dữ liệu được lưu thành những bảng nào, schema và bố cục vật lý ra sao, vì sao?** (tiêu chí Lưu trữ và schema, phần thiết kế bảng: trường chung/trường riêng, partition, sắp xếp; chất lượng dữ liệu)
3. **Định dạng và cách partition ảnh hưởng thế nào đến dung lượng và tốc độ?** (tiêu chí Thí nghiệm định dạng lưu trữ, 15 điểm: E1, E3)

Chỗ nối với người khác:
- B nhận từ A: file raw trong `gharchive-raw` + manifest; cách chạy job (`scripts/submit.sh`).
- B giao cho C: `lake.silver.events` và 6 bảng `lake.silver.*_events`; quyết định tách bot (`is_bot`) và gom theo `repo_id`.
- Cơ chế snapshot/commit Iceberg do A trình bày (mục 4.4); B giải thích vì sao chọn partition giúp việc ghi đè an toàn.

## 2. Luồng của mảng B

```
raw .json.gz (1 dòng = 1 event JSON)
  │ jobs/bronze/load_day.py   parse CHỈ phong bì (schema tường minh), payload giữ nguyên chuỗi
  ▼
lake.bronze.gh_events  (partition source_date, sắp theo event_type, created_at)   + lake.bronze.quarantine
  │ jobs/silver/events.py     khử trùng event_id, bỏ payload, thêm event_date/event_hour/is_bot/repo_owner
  ▼
lake.silver.events     (partition ngày created_at, WRITE ORDERED BY repo_id)
  │ jobs/silver/typed.py + jobs/silver/schemas.py   from_json(payload, StructType viết tay) cho 6 loại
  ▼
lake.silver.{push, pull_request, issues, issue_comment, fork, watch}_events
```

## 3. Những file B phải hiểu

### 3.1. Schema nguồn

| File | Nội dung |
|---|---|
| `docs/event-schema.md` | Phong bì chung (`id, type, actor, repo, org, payload, public, created_at`), 15 loại event, payload của 6 loại có bảng riêng, tỷ lệ null đo trên 117,7M event, thay đổi schema từ 07/10/2025 |
| `scripts/print_payload_schemas.py` → `docs/data/payload_schemas_2025-03-12-15.txt` | Suy luận schema payload trên **mẫu 1 giờ** (283.110 event) để chọn field. Không suy luận trên toàn bộ dữ liệu |
| `scripts/schema_profile.sql` → `docs/data/schema_profile_2025-03.txt` | Tỷ lệ null từng cột, phân bố loại event, giá trị của `action`, field cấp 1 của 9 loại không có bảng riêng |
| `docs/architecture.md` mục 1–3; `docs/data/probe_monthly_h15.csv` | Vì sao chọn 21 ngày tháng 3/2025 (mục 3.1 của báo cáo) |

Điểm then chốt về chọn dữ liệu: từ 07/10/2025 GitHub bỏ `payload.commits`, `size`, `distinct_size` của PushEvent và `author_association`; dữ liệu sau mốc này còn ít hơn nhiều (file giờ 15 giảm từ ~100 MB xuống 3–50 MB, giờ mẫu 11/2026 không còn PushEvent). Lấy 3 tuần trọn trước mốc: đủ field, đủ 100M+ event, cân bằng ngày thường và cuối tuần. Đề khuyến nghị 6–24 tháng, nhưng 6 tháng trước mốc đó khoảng 500 GB, vượt hạ tầng.

### 3.2. Code các tầng

**`jobs/bronze/load_day.py`** (mỗi lần xử lý 1 ngày raw D):
- `spark.read.text` 24 file của ngày D, mỗi dòng một event.
- `from_json(value, ENVELOPE)`: `ENVELOPE` khai báo `payload` là **StringType**, nên JSON con giữ nguyên văn và không có bước suy luận schema.
- Dòng thiếu `id`, `type` hoặc `created_at` → `lake.bronze.quarantine` kèm nguyên văn và lý do.
- `writeTo(...).overwritePartitions()`: ghi đè partition `source_date = D`.
- So số dòng ghi được (+ quarantine) với tổng `lines` trong manifest của A → in `check=OK` hoặc `MISMATCH`.
- DDL: partition `source_date`, `WRITE LOCALLY ORDERED BY event_type, created_at`, zstd, file mục tiêu 256 MB.

**`jobs/silver/events.py`** (mỗi lần 1 ngày D theo `created_at`):
- Lấy bronze có `created_at` trong [D, D+1); `dropDuplicates(["event_id"])`; bỏ `payload`.
- `with_common`: `event_date`, `event_hour`, `is_bot` (login kết thúc bằng `[bot]`), `repo_owner`.
- Partition `days(created_at)`, `WRITE ORDERED BY repo_id` → min/max `repo_id` của các file tách rời nhau, truy vấn một repo bỏ qua được phần lớn file.

**`jobs/silver/schemas.py` + `jobs/silver/typed.py`**:
- Mỗi loại event một `StructType` viết tay, chỉ khai báo field phân tích cần. `from_json` bỏ qua field không khai báo: GitHub thêm field không làm hỏng job, field bị bỏ thì thành null.
- Mỗi bảng typed lặp lại 8 cột chung (`event_id, created_at, event_date, actor_id, actor_login, is_bot, repo_id, repo_name`) để phân tích không phải join về `silver.events`.
- Ví dụ đổi kiểu: `pull_request.merged_at` chuỗi → timestamp; `issue.labels[].name` (mảng struct) → `array<string>`; `is_pr_comment = issue.pull_request IS NOT NULL`.

**`docs/transformation-spec.md`**: đặc tả từng cột, từng tầng (deliverable bắt buộc của đề). Mục 6 so sánh 3 cách lưu (bảng rộng / bảng chung + bảng riêng / payload chuỗi) — đây là câu trả lời cho yêu cầu "chiến lược trường chung và trường riêng".

### 3.3. Chất lượng dữ liệu

`docs/data-quality.md`, chạy bằng `scripts/check_backfill.sql`, `scripts/data_quality.sql`, `scripts/check_day.sql`. Nắm từng mục: đầy đủ raw, parse, trùng, thời gian, bot, đổi tên repo, nhất quán trong payload, field bị bỏ, những gì không kiểm tra được.

### 3.4. Thí nghiệm E1 và E3

| File | Nội dung |
|---|---|
| `jobs/experiments/e1_formats.py`, `experiments/run_e1.sh` | Cùng 11 cột của 2 ngày (11,68M event) đọc từ 4 nguồn: `json_gz` (file raw gốc), `parquet_snappy`, `parquet_zstd`, `iceberg_zstd` (chính bảng bronze). 5 truy vấn: `scan_all`, `count_by_type`, `one_repo`, `fork_events`, `distinct_actor` |
| `experiments/e1_read_summary.py` | Lấy byte thực đọc và thời gian từ event log → `e1_read.csv` |
| `jobs/experiments/e3_layouts.py`, `experiments/run_e3.sh` | Ghi tuần đầu của `silver.events` thành 3 bảng chỉ khác partition: L1 `days`, L2 `months + bucket(16, repo_id)`, L3 `days + event_type`; đo bằng Trino `EXPLAIN ANALYZE` (split, dòng, byte đọc) |

## 4. Số liệu B phải nhớ

| Nội dung | Số | Nguồn |
|---|---|---|
| Dữ liệu | 21 ngày, 117.726.695 event, 50,43 GiB gz; 15 loại event, PushEvent 64,79 % | `docs/data/ingest_…txt`, `schema_profile_2025-03.txt` |
| Ngày mẫu 12/03 | 2,73 GiB gz, 20,3 GiB giải nén (nén 7,4×), 6.005.191 event | `docs/data/sample_2025-03-12.txt` |
| Bronze → silver | 117.726.695 → 117.726.613 (82 dòng trùng, 78 id; mọi bản trùng giống hệt nhau trong cùng file giờ) | `backfill_check_2025-03.txt`, `data-quality.md` mục 3 |
| Dung lượng | bronze 36,92 GB; silver.events 2,23 GB (~6 % bronze); push_events 5,84 GB | `transformation-spec.md` mục 6 |
| 6 bảng typed | 81,7 % số event | `event-schema.md` mục 2 |
| Quarantine | 0 dòng; bronze + quarantine = manifest cả 21 ngày | `backfill_check` |
| Bot | 24,04 % event, 4.829 / 5.440.986 actor; còn tài khoản tự động không có `[bot]` (RayhanZuck 3.562.784 event) | `data_quality_2025-03.txt` |
| Khác | `org` thiếu 76,42 % (repo cá nhân); 126.452 repo đổi tên (1,36 %); 0 event lệch giờ so với file | `data-quality.md` |
| E1 dung lượng | json_gz 5,77 GiB; parquet_snappy 8,64 (×1,50); parquet_zstd 3,94; iceberg_zstd 3,93 (×0,68) | `e1_sizes.csv` |
| E1 thời gian | scan_all 106,93 / 45,20 / 41,60 / 40,28 s; count_by_type 39,11 / 1,52 / 0,94 / 0,68 s | `e1.csv` |
| E1 throughput | json 109 nghìn dòng/s, iceberg 290 nghìn; json đọc 5,77 GiB cho **mọi** truy vấn | `e1_read.csv` |
| E1 bài học pruning | lọc partition bằng chuỗi: đọc 117,7M dòng / 33,38 GiB, scan_all 123,39 s; lọc bằng DATE: 11,68M / 3,82 GiB, 40,28 s | `e1_nopruning*` |
| E3 file | L1 7 file ~100 MB; L2 16 file 44–48 MB; L3 105 file, 82 KB → 67,6 MB, tổng lớn hơn L1 20 % | `e3_files.txt` |
| E3 pruning | one_day: L1 đọc 1 split; one_repo: L2 đọc 1 split, L3 phải mở 105 split (116 MB); one_type: L3 đọc 0,39M dòng | `e3_scan.csv` |

## 5. Lệnh B tự chạy để hiểu

### 5.1. Trên máy A (Ubuntu, gốc repo, Trino bật, đã định nghĩa hàm `trino` theo `docs/screenshots.md` mục 1)

1. Một event thô: lệnh S09 (`curl … | gunzip | head -n 1 | python3 -m json.tool`). Chỉ ra phong bì và `payload` lồng nhau.
2. Bảng và DDL: S11, S12, S13. So `SHOW CREATE TABLE` với DDL trong `load_day.py`, `events.py`.
3. Xem payload thô trong bronze, rồi cùng event đó đã tách cột:
   ```bash
   trino --execute "SELECT event_id, substr(payload, 1, 300) FROM lake.bronze.gh_events WHERE source_date = DATE '2025-03-12' AND event_type = 'PullRequestEvent' LIMIT 1"
   trino --execute "SELECT * FROM lake.silver.pull_request_events WHERE event_id = <event_id vừa thấy>"
   ```
4. Khớp số dòng các tầng: `trino < scripts/check_day.sql` (1 ngày) và S15 `trino < scripts/check_backfill.sql` (21 ngày).
5. Chất lượng dữ liệu: S10 (`schema_profile.sql`, 2–3 phút), S16 (`data_quality.sql`, 6–8 phút).
6. E1, E3: đọc `experiments/results/e1.csv`, `e1_sizes.csv`, `e1_read.csv`, `e3_files.txt`, `e3_scan.csv` bằng `column -s, -t < …`; chạy lại một `EXPLAIN ANALYZE` của E3 (lệnh S42) và chỉ ra dòng `Input: … rows` và số split.

Không chạy lại `run_e1.sh` (27 phút) hay `run_e3.sh`: các script này ghi đè kết quả đang dùng trong báo cáo.

### 5.2. Trên máy B: dựng lại hệ thống với 1 ngày dữ liệu

Đây là bằng chứng "tái lập được" và là lần B tự chạy toàn bộ code của mảng mình. Làm theo `README.md`, mục "Cài đặt từ đầu":
1. Bước 1–6 như README (WSL, k3d, Secret/MinIO/Postgres, image, Spark Operator, Trino). Phần lớn thời gian là chờ tải image.
2. Bước 7: thay Job 21 ngày bằng Job 1 ngày: `kubectl apply -f ingestion/k8s/download-test-2025-03-12.yaml` (khoảng 10 phút), rồi `bash scripts/check_ingest.sh 2025-03-12 2025-03-12`.
3. Bước 8 cho một ngày (Trino tắt trong lúc chạy):
   ```bash
   bash scripts/submit.sh bronze-0312 4 jobs/bronze/load_day.py --start 2025-03-12
   bash scripts/submit.sh silver-0312 4 jobs/silver/events.py --start 2025-03-12
   bash scripts/submit.sh typed-0312 4 jobs/silver/typed.py --start 2025-03-12
   ```
   Đúng: `BRONZE 2025-03-12 manifest_lines=6005191 bronze=6005191 quarantine=0 check=OK`; bật Trino rồi `check_day.sql` cho bronze 6.005.191, silver 6.005.190, mọi loại `OK` (so với `docs/data/day_run_2025-03-12.txt`).
4. Chạy lại bronze ngày đó lần nữa: số dòng không đổi (ghi đè partition, không trùng).
5. Bước 9–10 (gold, Superset) nếu còn thời gian, để C thử dashboard trên 1 ngày.
6. Mọi chỗ README thiếu, sai, hoặc phải làm khác → ghi `docs/repro-notes.md` (bước nào, lỗi gì, đã xử lý ra sao) để A sửa README.

Máy B không đủ tài nguyên thì giảm còn 1 agent và 2 executor; ghi lại vào `repro-notes.md`.

## 6. Ảnh B chụp

S09–S13 (mục 4.1–4.3), S15, S16 (mục 5), S36–S38 (8.1 E1), S41–S43 (8.3 E3). Tất cả cần Trino hoặc chỉ mở file, không cần chạy Spark. Lệnh, kết quả đúng và mục điền: `docs/screenshots.md`.

## 7. Mục báo cáo B phụ trách

3.1 Chọn khoảng dữ liệu; 4.1 Event schema; 4.2 Các tầng raw → bronze → silver → gold; 4.3 Chiến lược trường chung và trường riêng; 5 Chất lượng dữ liệu; 8.1 E1; 8.3 E3.

Cách rà: đọc từng câu trong Word, mỗi con số phải tìm thấy trong file ở mục 4. Đối chiếu bảng cột trong báo cáo với code (`load_day.py`, `events.py`, `schemas.py`, `typed.py`).

## 8. Câu hỏi bảo vệ dự kiến

| Câu hỏi | Ý trả lời |
|---|---|
| Vì sao bronze giữ payload dạng chuỗi? | Không mất field nào; GitHub đổi payload không làm hỏng job; muốn thêm bảng typed mới thì chỉ cần chạy lại từ bronze, không phải tải lại raw. Silver mới tách cột để truy vấn nhanh |
| Vì sao không `inferSchema` trên toàn bộ dữ liệu? | Tốn một lượt quét toàn bộ, schema suy luận thay đổi theo dữ liệu (field hiếm, kiểu lẫn lộn) nên mỗi lần chạy có thể ra schema khác. Nhóm suy luận trên mẫu 1 giờ để chọn field, rồi viết StructType tường minh |
| Chiến lược trường chung/trường riêng là gì? | Bảng chung `silver.events` (14 cột, mọi event, không payload) cho các phân tích đếm; 6 bảng riêng có cột kiểu rõ ràng cho push/PR/issue/comment/fork/sao, mỗi bảng lặp 8 cột chung để khỏi join. So sánh 3 cách ở `transformation-spec.md` mục 6 |
| Vì sao chỉ 6/15 loại có bảng riêng? | 6 loại này chiếm 81,7 % event và đủ cho mọi phân tích bắt buộc; 9 loại còn lại vẫn có cột chung trong silver và payload nguyên trong bronze |
| Vì sao bronze partition theo `source_date` mà không theo `created_at`? | Ghi đè partition ngày D không bao giờ xoá được dữ liệu ngày bên cạnh, kể cả khi có event lệch ngày. Silver thì lọc theo `created_at` cho đúng nghĩa thời gian |
| Xử lý trùng thế nào? | 82 dòng thừa (78 id), đều là cùng dòng JSON lặp trong cùng file giờ, giống hệt nhau → `dropDuplicates(event_id)` ở silver. Bronze giữ nguyên để khớp từng dòng với raw |
| Bot xử lý thế nào? Có sót không? | `is_bot` theo hậu tố `[bot]`: 24 % event. Metric về người bỏ bot, metric khối lượng giữ. Sót tài khoản tự động không có hậu tố (RayhanZuck ~170 nghìn event/ngày); ít ảnh hưởng metric đếm người khác nhau, nên A9 có thêm điều kiện `eligible` |
| Vì sao Parquet snappy lớn hơn JSON gz? | Phần lớn dung lượng là cột `payload` (chuỗi JSON dài): định dạng cột không giúp gì với cột này, và snappy nén yếu hơn gzip. zstd thì nhỏ hơn JSON gz 32 % |
| Parquet/Iceberg nhanh hơn JSON ở đâu, vì sao? | Chỉ đọc cột cần (count_by_type đọc gần 0 byte, nhanh hơn 26–58 lần); JSON luôn phải giải nén và parse hết 5,77 GiB. Riêng scan_all đọc cả payload nên chỉ nhanh hơn 2,4–2,7 lần |
| Iceberg hơn Parquet thường ở đâu? | Cùng file Parquet bên dưới nên tốc độ gần bằng; lợi thế là metadata: lọc partition/min-max từ manifest khi lập kế hoạch, ghi đè từng partition, snapshot, schema evolution. Bài học E1: lọc partition sai kiểu (chuỗi) thì mất pruning, đọc gấp 10 lần |
| E3 kết luận gì? Vì sao không chọn L3? | Mỗi layout chỉ thắng ở kiểu truy vấn khớp partition. L3 sinh 105 file nhỏ và lệch (82 KB → 67,6 MB), một năm sẽ ~5.500 partition; one_repo trên L3 phải mở cả 105 file. Giữ partition theo ngày + sắp theo `repo_id` bên trong file: one_repo trên silver chỉ đọc 9,45M / 39,1M dòng |
| Dữ liệu sau 10/2025 thì sao? | Mất field và ít event hẳn; nếu vắt qua mốc thì phải đo null theo tháng và đánh dấu field không dùng được. Đó là lý do chọn tháng 3/2025 |

## 9. Việc còn lại của B

1. Dựng lại hệ thống trên máy B với 1 ngày dữ liệu (mục 5.2), ghi `docs/repro-notes.md`. Bắt đầu sớm vì phần chờ tải image lâu.
2. Ngồi máy A chụp ảnh phần mình (mục 6). Chọn lúc Trino đang bật, không trùng lúc A chạy Spark.
3. Rà mục báo cáo của mình (mục 7), làm 5–6 phút slide: một event JSON → bronze → silver → typed; bảng dung lượng các tầng; chất lượng dữ liệu; biểu đồ E1 và bảng E3.
4. Demo phần mình: event thô → bảng bronze có payload chuỗi → bảng typed có cột kiểu rõ ràng → `check_day.sql` khớp số dòng → kết quả E1/E3.

## 10. Đọc thêm

`docs/event-schema.md`, `docs/transformation-spec.md`, `docs/data-quality.md` (toàn bộ); `docs/experiments.md` mục E1, E3; `docs/architecture.md` mục 1–3.
