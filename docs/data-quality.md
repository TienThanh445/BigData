# Báo cáo chất lượng dữ liệu (2025-03-03 → 2025-03-23)

Tóm tắt: dữ liệu tải về đủ và nguyên vẹn (504/504 file giờ, không dòng JSON hỏng). Vấn đề thật sự gặp phải:
- 82 dòng trùng `event_id`, đã khử ở silver;
- khoảng một phần tư số event do bot sinh ra, và có những tài khoản tự động không mang hậu tố `[bot]`;
- 1,4 % repo đổi tên trong kỳ;
- vài nghìn event PR có trạng thái lệch với hành động.

Mỗi mục dưới đây ghi rõ lệnh và file kết quả để chạy lại.

| Kiểm tra | Lệnh (chạy ở gốc repo, trong Ubuntu) | Kết quả |
|---|---|---|
| Raw và manifest theo ngày | `bash scripts/check_ingest.sh 2025-03-03 2025-03-23` | `docs/data/ingest_2025-03-03_2025-03-23.txt` |
| Bronze = manifest, quarantine, bronze vs silver, bảng typed | `kubectl -n serving exec -i deploy/trino-coordinator -- trino --output-format=ALIGNED < scripts/check_backfill.sql` | `docs/data/backfill_check_2025-03.txt` |
| Null, trùng, thời gian, bot, đổi tên, field bị bỏ | `kubectl -n serving exec -i deploy/trino-coordinator -- trino --output-format=ALIGNED < scripts/data_quality.sql 2>/dev/null` (khoảng khoảng 10 phút) | `docs/data/data_quality_2025-03.txt` |
| Tỷ lệ null từng cột, field có điều kiện | `... < scripts/schema_profile.sql` (khoảng 2–3 phút) | `docs/data/schema_profile_2025-03.txt` |

## 1. Đầy đủ của dữ liệu raw

| Chỉ số | Giá trị |
|---|---|
| File giờ cần có | 21 ngày × 24 = 504 |
| File có trong `gharchive-raw` | **504**, không giờ nào `missing`, `error` hay `conflict` |
| Dung lượng | 50,42 GiB gz |
| Số dòng (event) theo manifest | 117.726.695 |
| File gzip hỏng | 0: downloader giải nén toàn bộ từng file để đếm dòng trước khi tải lên |
| Tải thiếu | 0: kích thước từng file khớp với HTTP HEAD của nguồn |

Trạng thái trong manifest: 480 giờ `ok`, 24 giờ ngày 12/03 `skipped`, vì ngày này đã tải ở lần thử trước, và bản ghi manifest của lần đầu được giữ nguyên. Chạy lại Job tải lần thứ hai (01/12/2026) cho 504 `skipped` trong 44 giây, không ghi đè object nào. Kiểm tra lại: `kubectl -n orchestration delete job download-2025-03 && kubectl apply -f ingestion/k8s/download-2025-03.yaml`, rồi xem `kubectl -n orchestration logs job/download-2025-03 | tail`.

## 2. Parse JSON

| Chỉ số | Giá trị | Nguồn |
|---|---|---|
| Dòng không parse được hoặc thiếu `id`/`type`/`created_at` | **0** (bảng `lake.bronze.quarantine` rỗng) | `backfill_check`, `data_quality` truy vấn 1 |
| Bronze + quarantine = số dòng manifest | đúng ở cả 21 ngày (`check=OK`) | log job bronze, `backfill_check` |
| Event thiếu actor hoặc repo | 0 | `data_quality` truy vấn 1 |
| Event không công khai (`public = false`) | 0 | `data_quality` truy vấn 1 |
| Payload rỗng `{}` | 390.658 | `data_quality` truy vấn 1, 1b |

Payload rỗng gồm 390.653 PublicEvent (đếm ở bronze, tính cả 1 bản trùng) và 5 IssueCommentEvent (truy vấn 1b). PublicEvent chỉ báo "repo vừa chuyển sang công khai", nên payload rỗng là đúng thiết kế. 5 IssueCommentEvent rỗng là lỗi thật của dữ liệu nguồn: ở silver, các dòng này có mọi cột riêng bằng null (mục 7).

Không có dòng hỏng nên quarantine chưa phải dùng tới. Cơ chế vẫn được giữ: dòng hỏng được ghi kèm nguyên văn và lý do, còn job in `MISMATCH` nếu số dòng không khớp manifest.

## 3. Trùng lặp `event_id`

| Chỉ số | Giá trị |
|---|---|
| `event_id` xuất hiện nhiều hơn 1 lần trong bronze | 78 id (41 / 5 / 32 theo từng tuần) |
| Dòng thừa | **82** (117.726.695 bronze − 117.726.613 silver) |
| Bản trùng nằm ở 2 file giờ khác nhau | 0 |
| Bản trùng khác `created_at` hoặc khác payload | 0 (so bằng sha256 của payload) |
| Ngày nhiều nhất | 05/03: 30 dòng thừa |
| Còn trùng trong silver | 0: ngày 05/03 có 5.874.714 dòng và đúng 5.874.714 `event_id` khác nhau (truy vấn 5) |

Mọi bản trùng là **cùng một dòng JSON lặp lại trong cùng một file giờ** của GH Archive. Vì các bản giống hệt nhau, silver giữ bản nào cũng được (`dropDuplicates(["event_id"])`). Bronze vẫn giữ cả bản trùng để khớp từng dòng với file raw.

Số dòng thừa theo ngày: cột `bronze_minus_silver` trong `docs/data/backfill_check_2025-03.txt`.

## 4. Thời gian

| Chỉ số | Giá trị |
|---|---|
| `created_at` sớm nhất / muộn nhất | 2025-03-03 00:00:00 / 2025-03-23 23:59:59 UTC |
| Event có `created_at` khác ngày của file raw | 0 (`check_backfill` truy vấn 3) |
| Event có `created_at` khác **giờ** của file raw | 0: cả 117.726.695 event nằm đúng giờ của file chứa nó (`data_quality` truy vấn 2) |

Vì không có event lệch giờ nên partition bronze theo `source_date` và partition silver theo `created_at` cho cùng một tập ngày. Silver vẫn lọc theo `created_at`, để đúng cả khi sau này có dữ liệu lệch.

## 5. Bot và tài khoản tự động

| Chỉ số | Giá trị |
|---|---|
| Event do bot (login kết thúc bằng `[bot]`) | 28.297.737 = **24,04 %** |
| Actor là bot | 4.829 trên 5.440.986 (0,09 %) |
| Loại event có tỷ lệ bot cao nhất | CommitCommentEvent 53,7 %, ReleaseEvent 42,0 %, IssueCommentEvent 40,4 % (`schema_profile` truy vấn 2) |

**Quyết định:** mọi metric về người đóng góp đều bỏ bot:
- `human_actors` trong gold;
- A5 (mức tập trung contributor);
- A8 (z-score tính trên số người hoạt động mỗi ngày);
- A9 (người mở issue và người phản hồi đều phải không phải bot).

Metric "khối lượng" (A1, A7, dashboard Tổng quan) vẫn đếm cả bot, nhưng có cột `bot_events` riêng để thấy phần đóng góp của bot.

**Giới hạn của quy tắc `[bot]`:** quy tắc này chỉ nhận ra bot chính thức của GitHub App. 15 tài khoản không có hậu tố mà hoạt động nhiều nhất đều sinh từ khoảng 8.200 event/ngày trở lên, mức không thể làm bằng tay (`data_quality` truy vấn 7). Ví dụ:
- `RayhanZuck`: 3.562.784 event trong 21 ngày, khoảng 170 nghìn event/ngày (gần 2 event/giây), chỉ trên 8 repo;
- `direwolf-github`: push vào 65.461 repo khác nhau.

Ảnh hưởng của giới hạn này:
- Không đáng kể với các metric đếm người khác nhau (A8, `human_actors`), vì mỗi tài khoản như vậy chỉ được đếm 1 lần mỗi ngày.
- Đáng kể với số event của "người".

Vì vậy A9 có thêm điều kiện `eligible` (ít nhất 5 người mở issue, không ai chiếm quá 50 %) để loại các luồng issue tự động (`docs/analytics.md`, A9). Hạn chế này được ghi trong phần hạn chế của A9.

## 6. Repo đổi tên

126.452 trên 9.270.550 repo (**1,36 %**) có nhiều hơn một `repo_name` trong 21 ngày. Một repo có tới 143 tên khác nhau (`data_quality` truy vấn 8). Nguyên nhân có thể là đổi tên repo hoặc chuyển repo sang chủ khác (tên có dạng `owner/name`, nên đổi chủ thì tên cũng đổi).

Xử lý:
- mọi phép gom nhóm theo repo dùng `repo_id`, không dùng `repo_name`;
- tên hiển thị là tên mới nhất trong nhóm (`max_by(repo_name, created_at)` ở gold và A8/A9).

## 7. Tính nhất quán bên trong payload

| Kiểm tra | Kết quả | Nhận xét |
|---|---|---|
| PR `merged = true` mà thiếu `merged_at`, hoặc ngược lại | 0 | nhất quán |
| PR `action = closed` mà `closed_at` null | 98 / 3.613.867 (0,003 %) | GitHub ghi thiếu |
| PR `action = opened` mà `state` khác `open` | 10.769 / 3.870.888 (0,28 %) | snapshot PR trong payload chụp sau khi PR đã đóng (thường là PR đóng ngay sau khi mở) |
| IssueCommentEvent thiếu `action` | 5 / 4.437.285 | payload rỗng `{}` (mục 2); mọi cột riêng đều null, không ảnh hưởng A6, A9 vì không nối được với issue nào |
| `issue_closed_at` null | 60,98 % | đúng thiết kế: null khi issue chưa đóng |
| `pr_closed_at` null | 51,81 % | đúng thiết kế |

Các dòng lệch được giữ nguyên, không sửa. Phân tích PR (A3) dựa vào `action` và `merged` của event `closed`, không dựa vào `state` của event `opened`, nên không bị ảnh hưởng.

## 8. Field bị GitHub bỏ từ 07/10/2025

Kiểm tra trên toàn bộ bronze (`data_quality` truy vấn 9):

| Loại | Field | % event có field |
|---|---|---|
| PushEvent | `payload.commits`, `payload.size` | 100 |
| PullRequestEvent, IssuesEvent, IssueCommentEvent | `author_association` | 100 |

Khoảng dữ liệu nằm hẳn trước mốc thay đổi, nên không có schema lẫn lộn và không phải đo tỷ lệ null theo tháng. Dữ liệu sau mốc này vừa thiếu field vừa ít event hơn nhiều (`docs/architecture.md` mục 2); đó là lý do chọn tháng 3/2025.

## 9. Những gì không kiểm tra được

- GH Archive chỉ chứa event công khai. Repo private và hoạt động trước khi repo chuyển public không có trong dữ liệu.
- GH Archive thu dữ liệu qua GitHub Events API. Nhóm không có nguồn độc lập để kiểm tra xem có event nào bị sót hay không, nên số tuyệt đối nên hiểu là số event mà GH Archive ghi được, không phải toàn bộ hoạt động trên GitHub.
- Đối chiếu một số repo với trang GitHub thật là việc của B (`docs/analytics.md`, mục cuối).
