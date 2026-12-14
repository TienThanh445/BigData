# Schema sự kiện GH Archive (dữ liệu 2025-03-03 → 2025-03-23)

Mỗi file GH Archive là một giờ UTC, nén gzip, mỗi dòng là một JSON event của GitHub Events API. Tài liệu này mô tả cấu trúc của JSON đó: phần trường chung, payload của từng loại event, field nào nhóm giữ lại, tỷ lệ null đo trên toàn bộ 117,7 triệu event, và thay đổi schema theo thời gian. Cách các field được biến đổi qua từng tầng: `docs/transformation-spec.md`.

Nguồn số liệu và lệnh chạy lại:

| Số liệu | Lệnh | Kết quả |
|---|---|---|
| Schema suy luận trên mẫu 1 giờ (2025-03-12 giờ 15, 283.110 event) | `scripts/print_payload_schemas.py` (lệnh ở đầu file) | `docs/data/payload_schemas_2025-03-12-15.txt` |
| Tỷ lệ null, phân bố loại event, miền giá trị `action` (21 ngày) | `kubectl -n serving exec -i deploy/trino-coordinator -- trino --output-format=ALIGNED < scripts/schema_profile.sql` | `docs/data/schema_profile_2025-03.txt` |
| Field cấp 1 của payload 9 loại event không có bảng riêng (ngày 2025-03-12) | `scripts/schema_profile.sql` truy vấn 6 | `docs/data/schema_profile_2025-03.txt` |
| Field bị GitHub bỏ từ 10/2025 | `scripts/data_quality.sql` truy vấn 9; `docs/architecture.md` mục 2 | `docs/data/data_quality_2025-03.txt` |

## 1. Các trường chung

Mọi event có cùng các trường chung (theo `printSchema` trên mẫu; tỷ lệ null đo trên bronze, 117.726.695 dòng):

| Field JSON | Kiểu JSON | Ý nghĩa | Giữ ở bronze thành | Null / thiếu |
|---|---|---|---|---|
| `id` | chuỗi số | ID event, duy nhất toàn cục | `event_id` bigint | 0 |
| `type` | chuỗi | loại event, 15 giá trị | `event_type` | 0 |
| `created_at` | chuỗi ISO-8601 UTC | thời điểm event | `created_at` timestamp | 0 |
| `actor.{id, login}` | số, chuỗi | người/bot gây ra event | `actor_id`, `actor_login` | 0 |
| `actor.{display_login, gravatar_id, url, avatar_url}` | chuỗi | thông tin hiển thị | bỏ | |
| `repo.{id, name}` | số, chuỗi `owner/name` | repo của event | `repo_id`, `repo_name` | 0 |
| `repo.url` | chuỗi | URL API | bỏ | |
| `org.{id, login}` | số, chuỗi | tổ chức sở hữu repo | `org_id`, `org_login` | **76,42 %** không có `org` (repo của cá nhân): thiếu theo thiết kế, không phải lỗi |
| `org.{gravatar_id, url, avatar_url}` | chuỗi | | bỏ | |
| `public` | boolean | event công khai | `public` | 0; mọi event đều `true` (GH Archive chỉ chứa event công khai) |
| `payload` | object | nội dung riêng theo `type` | `payload` dạng chuỗi JSON | 0 |

## 2. Các loại event và nơi lưu

15 loại event trong 21 ngày (sau khi bỏ dòng trùng, `silver.events`):

| Loại | Event | % | % do bot | Payload được tách vào |
|---|---|---|---|---|
| PushEvent | 76.271.061 | 64,79 | 27,2 | `silver.push_events` |
| CreateEvent | 13.348.987 | 11,34 | 13,0 | (chỉ cột chung; payload ở bronze) |
| PullRequestEvent | 7.521.484 | 6,39 | 29,3 | `silver.pull_request_events` |
| WatchEvent (gắn sao) | 4.856.997 | 4,13 | 0,0 | `silver.watch_events` |
| IssueCommentEvent | 4.437.285 | 3,77 | 40,4 | `silver.issue_comment_events` |
| DeleteEvent | 2.922.341 | 2,48 | 27,9 | (chỉ cột chung) |
| PullRequestReviewEvent | 2.236.645 | 1,90 | 15,6 | (chỉ cột chung) |
| IssuesEvent | 1.944.872 | 1,65 | 5,1 | `silver.issues_events` |
| PullRequestReviewCommentEvent | 1.403.853 | 1,19 | 16,5 | (chỉ cột chung) |
| ForkEvent | 1.142.944 | 0,97 | 0,0 | `silver.fork_events` |
| ReleaseEvent | 635.922 | 0,54 | 42,0 | (chỉ cột chung) |
| PublicEvent | 390.652 | 0,33 | 0,0 | (chỉ cột chung) |
| MemberEvent | 388.554 | 0,33 | 9,9 | (chỉ cột chung) |
| GollumEvent (wiki) | 145.791 | 0,12 | 0,4 | (chỉ cột chung) |
| CommitCommentEvent | 79.225 | 0,07 | 53,7 | (chỉ cột chung) |

6 loại có bảng riêng chiếm 81,7 % số event và đủ cho mọi phân tích bắt buộc (push, PR, issue, comment, fork, sao).

## 3. Payload của 6 loại có bảng riêng

Payload rất lồng nhau: `pull_request` có 47 field cấp 2, `forkee` (toàn bộ object repo mới) có 79 field, nhiều field là object con (`user`, `head`, `base`, `labels[]`, `_links`…). Nhóm chỉ khai báo các field phân tích cần (`jobs/silver/schemas.py`); phần còn lại vẫn nằm nguyên trong `bronze.payload`.

Tỷ lệ null đo trên bảng silver tương ứng (21 ngày). "0" nghĩa là không có dòng null nào hiện ra ở độ chính xác 0,001 %.

### PushEvent → `push_events` (76.271.061 dòng)

| Field payload | Kiểu | Ý nghĩa | Cột | Null % |
|---|---|---|---|---|
| `push_id` | long | ID lần push | `push_id` | 0 |
| `ref` | string | nhánh, dạng `refs/heads/<tên>` | `ref` | 0 (100 % là `refs/heads/…`) |
| `head`, `before` | string (SHA) | commit sau và trước khi push | `head`, `before` | 0 |
| `size` | long | số commit trong push | `size` | 0 (trung bình 4,18, lớn nhất 10.000) |
| `distinct_size` | long | số commit mới với repo | `distinct_size` | 0 |
| `commits[]` (`sha`, `message`, `author{name,email}`, `distinct`, `url`) | mảng struct | danh sách commit | không lấy | |
| `repository_id` | long | trùng `repo.id` | không lấy | |

### PullRequestEvent → `pull_request_events` (7.521.484 dòng)

| Field payload | Cột | Null % | Ghi chú |
|---|---|---|---|
| `action` | `action` | 0 | `opened` 51,46 %, `closed` 48,05 %, `reopened` 0,49 % |
| `number` | `pr_number` | 0 | số PR trong repo |
| `pull_request.id`, `.state`, `.merged`, `.draft` | `pr_id`, `pr_state`, `merged`, `draft` | 0 | |
| `pull_request.created_at` | `pr_created_at` | 0 | |
| `pull_request.closed_at` | `pr_closed_at` | 51,81 | null khi PR còn mở: hợp lý vì 51,46 % event là `opened` |
| `pull_request.merged_at` | `merged_at` | 63,52 | chỉ có khi đã merge |
| `pull_request.additions`, `.deletions`, `.changed_files`, `.commits` | cùng tên | 0 | kích thước PR |
| `pull_request.base.repo.id` | `base_repo_id` | 0 | repo đích của PR |

Kiểm tra field có điều kiện (`scripts/schema_profile.sql` truy vấn 5): không PR `merged` nào thiếu `merged_at` và ngược lại; 98 trên 3.613.867 event `closed` thiếu `closed_at`; 10.769 event `opened` có `state` khác `open`. Hai trường hợp cuối là dữ liệu GitHub ghi lệch (snapshot của PR được chụp sau khi trạng thái đã đổi), chiếm dưới 0,3 %, được giữ nguyên và ghi vào `docs/data-quality.md`.

### IssuesEvent → `issues_events` (1.944.872 dòng)

| Field payload | Cột | Null % | Ghi chú |
|---|---|---|---|
| `action` | `action` | 0 | `opened` 59,81 %, `closed` 38,65 %, `reopened` 1,54 % |
| `issue.id`, `.number`, `.state` | `issue_id`, `issue_number`, `issue_state` | 0 | |
| `issue.created_at` | `issue_created_at` | 0 | |
| `issue.closed_at` | `issue_closed_at` | 60,98 | null khi issue còn mở |
| `issue.comments` | `comments` | 0 | |
| `issue.labels[].name` | `labels` (`array<string>`) | 0 | 44,0 % issue có ít nhất 1 nhãn |

### IssueCommentEvent → `issue_comment_events` (4.437.285 dòng)

| Field payload | Cột | Null % | Ghi chú |
|---|---|---|---|
| `action` | `action` | 5 dòng | 5 dòng này có payload rỗng `{}` nên mọi cột riêng đều null; còn lại 100 % `created` |
| `issue.id`, `issue.number` | `issue_id`, `issue_number` | 0 | |
| `issue.pull_request` (có/không) | `is_pr_comment` | — | 62,73 % comment nằm trên PR, không phải issue. GitHub coi PR là một loại issue, nên comment trên PR cũng sinh IssueCommentEvent |
| `comment.id` | `comment_id` | 0 | |

### ForkEvent → `fork_events` (1.142.944 dòng)

`forkee.id` → `forkee_id`, `forkee.full_name` → `forkee_full_name`, null 0 %. `forkee` là cả object repo mới (79 field: `language`, `stargazers_count`, `license`, `topics`…), không lấy.

### WatchEvent → `watch_events` (4.856.997 dòng)

Payload chỉ có `action`, 100 % là `started`. Dù tên là "watch", đây là event **gắn sao** (star).

## 4. Payload của 9 loại còn lại

Chưa tách bảng riêng; payload còn nguyên trong `bronze.payload`. Field cấp 1 của payload, đo trên cả ngày 2025-03-12 (`scripts/schema_profile.sql` truy vấn 6; số đếm ở cột cuối là của ngày đó, truy vấn 7). Mỗi loại chỉ có đúng một tập field:

| Loại | Field cấp 1 của payload | Ý nghĩa, nếu cần dùng sau này |
|---|---|---|
| CreateEvent | `ref`, `ref_type`, `master_branch`, `description`, `pusher_type` | `ref_type`: `branch` 431.369, `repository` (repo mới tạo) 209.252, `tag` 45.881 |
| DeleteEvent | `ref`, `ref_type`, `pusher_type` | xoá `branch` (143.905) hoặc `tag` (10.420) |
| PullRequestReviewEvent | `action`, `review`, `pull_request` | `review.state`: `commented` 66.046, `approved` 64.458, `changes_requested` 6.424, `dismissed` 2.513 |
| PullRequestReviewCommentEvent | `action`, `comment`, `pull_request` | comment trên dòng code của PR |
| ReleaseEvent | `action`, `release` | `action` luôn là `published`; `release.tag_name`, `release.prerelease` có ở mọi event |
| MemberEvent | `action`, `member` | `action` luôn là `added`: thêm cộng tác viên |
| GollumEvent | `pages` | mảng trang wiki được sửa |
| CommitCommentEvent | `comment` | comment trên commit |
| PublicEvent | (rỗng) | repo chuyển sang công khai |

## 5. Thay đổi schema theo thời gian

GitHub đổi Events API từ **07/10/2025**: PushEvent mất `commits`, `size`, `distinct_size`; các event issue/PR/comment mất `author_association`. Đo thử 1 giờ `2026-11-18-15` (`docs/data/sample_2026-11-18-15.txt`): chỉ còn khoảng 4.500 event/giờ, không còn PushEvent, CreateEvent, DeleteEvent, `author_association` 0 %. Chi tiết: `docs/architecture.md` mục 2.

Khoảng dữ liệu của nhóm (03/2025) nằm hẳn trước mốc này, nên không có schema lẫn lộn. Kiểm tra trên toàn bộ bronze 21 ngày (`scripts/data_quality.sql` truy vấn 9):

| Loại | Field | % event có field |
|---|---|---|
| PushEvent | `commits`, `size` | 100 |
| PullRequestEvent, IssuesEvent, IssueCommentEvent | `author_association` | 100 |

Nếu sau này nạp thêm dữ liệu sau 10/2025, các cột `size`, `distinct_size` sẽ thành null mà job không lỗi (vì `from_json` không bắt buộc field). Khi đó phải đo tỷ lệ null theo tháng bằng truy vấn kiểu truy vấn 3 của `scripts/schema_profile.sql`, gom theo `date_trunc('month', created_at)`.

Thí nghiệm E8 (`docs/experiments.md`, `bash experiments/run_e8.sh`) thử đúng tình huống này trên bảng `lake.exp.e8_push_events`. Nạp một ngày từ payload đã bỏ `size`, `distinct_size` thì job không lỗi, hai cột đó NULL cho riêng ngày đó. Các thay đổi schema mà Iceberg hỗ trợ (thêm cột, nới kiểu `int` → `bigint`, đổi tên cột) chỉ ghi metadata (khoảng 35 ms) và không ghi lại file dữ liệu cũ. Không nên xoá cột khi nguồn tạm bỏ field: thêm lại cùng tên sẽ nhận field id mới, nên dữ liệu cũ đọc ra NULL.
