# Thành viên C: Phân tích, dashboard và tổng hợp

Bảng phân công chung: [README.md](README.md). Tài liệu này là mọi thứ C cần nắm để trình bày và trả lời câu hỏi về mảng của mình.

## 1. Phạm vi

C trả lời 3 câu hỏi của giảng viên:
1. **Dữ liệu cho thấy gì về hệ sinh thái mã nguồn mở, repo nào thay đổi nhanh?** (tiêu chí Phân tích, 15 điểm: gold, A1–A9, A8c, metric cộng đồng IRR72, ≥ 5 truy vấn quét dữ liệu lớn)
2. **Người dùng cuối xem kết quả ở đâu?** (tiêu chí Dashboard, 5 điểm: Superset 2 trang)
3. **Truy vấn phân tích lớn lên theo dữ liệu thế nào, và Spark thực thi nó ra sao?** (E2 quy mô dữ liệu, E6 execution plan)

Ngoài ra C phụ trách phần **tổng hợp**: mở đầu, đánh giá, kết luận của báo cáo, ghép báo cáo và slide bản cuối, dẫn tập demo (tiêu chí Báo cáo, 5 điểm).

Chỗ nối với người khác:
- C nhận từ B: `lake.silver.events` và 6 bảng typed; cột `is_bot`, gom theo `repo_id`.
- C nhận từ A: Trino, Superset đã cài; cách chạy job Spark (`scripts/submit.sh`).
- C giao cho A: truy vấn `jobs/experiments/scale_query.py` (cùng logic với A8) làm tải cho E4, E5.

## 2. Luồng của mảng C

```
lake.silver.* ──(jobs/gold/build.py, Spark)──► lake.gold.{daily_summary, event_type_hourly, repo_daily_activity,
                                                          repo_growth_daily, issue_response, community_metric}
lake.silver.* + lake.gold.* ──(Trino, jobs/analytics/aNN_*.sql)──► jobs/analytics/results/*.txt, timings.csv
lake.gold.* ──(Superset qua Trino, dashboards/build_dashboards.py)──► 2 dashboard, 15 biểu đồ
lake.silver.events ──(jobs/experiments/scale_query.py, Spark)──► E2 (3 cỡ dữ liệu), E6 (plan, 2 biến thể)
```

## 3. Những file C phải hiểu

### 3.1. Bảng gold: `jobs/gold/build.py`

Mỗi bảng là một hàm trả về câu SQL, dựng lại toàn bộ bằng `CREATE OR REPLACE TABLE` (chạy lại cho cùng kết quả). Thứ tự có ý nghĩa: bảng sau đọc bảng trước.

| Bảng | 1 dòng = | Dùng cho |
|---|---|---|
| `daily_summary` | ngày | dashboard Tổng quan |
| `event_type_hourly` | giờ UTC × loại event | dashboard, phân bố thời gian |
| `repo_daily_activity` | ngày × repo (20,9M dòng): event theo loại, PR mở/merge, issue mở/đóng, sao, fork, `human_actors` | A4, A6 |
| `repo_growth_daily` | ngày × repo có ≥ 10 người: z-score so với 7 ngày trước | A8, dashboard Repo tăng nhanh |
| `issue_response` | issue do người mở (988.311 issue), thời điểm phản hồi đầu tiên | A9 |
| `community_metric` | repo có ≥ 10 issue: IRR72, giờ phản hồi trung vị, `eligible` | A9, dashboard |

Đặc tả chi tiết: `docs/transformation-spec.md` mục 7.

### 3.2. Phân tích: `jobs/analytics/*.sql`, `scripts/run_analytics.sh`, `docs/analytics.md`

| # | Câu hỏi của đề | File | Đọc từ | Kết quả chính |
|---|---|---|---|---|
| A1 | Khối lượng theo loại, repo hoạt động | `a01_volume_by_type.sql` | silver.events (quét toàn bộ) | ~39M event/tuần, ~4M repo/tuần; PushEvent ~65 % |
| A2 | Số contributor khác nhau | `a02_unique_contributors.sql` | silver.events (quét toàn bộ) | 5.440.986 actor; bot 0,09 % actor nhưng 24,0 % event; `approx_distinct` lệch +2,1 % |
| A3 | Mẫu Push/Issue/PR/Fork | `a03_pr_outcomes.sql` | pull_request_events + silver.events (quét toàn bộ) | ~3/4 PR đóng là merge (74,8–76,7 %); ~20 push mỗi PR mở |
| A4 | Quỹ đạo tăng trưởng | `a04_growth_trajectory.sql` | gold.repo_daily_activity | OpenManus 36.040 sao, bùng nổ ngày 07/03 (9.986 sao); 6/10 repo là AI agent / MCP |
| A5 | Mức tập trung contributor | `a05_…`, `a05b_…` | silver.events (quét toàn bộ) | Repo càng lớn: người đứng đầu chiếm ít hơn (0,329 → 0,157) nhưng Gini tăng (0,655 → 0,763) |
| A6 | Quan hệ issue ↔ PR | `a06_issue_pr_relation.sql` | 3 bảng typed + gold | 3,3 PR mỗi issue; 62,7 % comment nằm trên PR; thời gian đóng issue trung vị 68,9 giờ |
| A7 | Phân bố theo thời gian | `a07_time_distribution.sql` | silver.events (quét toàn bộ) | Đỉnh 12:00 UTC; cuối tuần bằng 76–92 % ngày thường |
| A8 | Repo tăng nhanh bất thường | `a08_…`, `a08b_…` | gold.repo_growth_daily | z = (x − mean)/(std + 1), x = số người/ngày, baseline 7 ngày; đầu bảng suitenumerique/docs (z 541); A8b: typescript-go và openai-agents-python cùng nổi 11/03 (đúng ngày công bố) |
| A8c | Tách theo loại hoạt động | `a08c_growth_by_signal.sql`, `a08d_…` | silver.events (quét toàn bộ, 18 s) | Theo người gắn sao: 14/15 trùng A8; theo người đóng góp: chỉ 1/15, chủ yếu repo môn học và đợt bình luận issue |
| A9 | Metric cộng đồng tự định nghĩa | `a09_…`, `a09b_…` | gold.community_metric | IRR72 trung vị 0,45 trên 5.231 repo eligible; gộp 0,427 |

**Metric cộng đồng IRR72** (phần dễ bị hỏi nhất; định nghĩa đầy đủ ở `docs/analytics.md` mục A9):
- Động cơ: người mới thường đóng góp đầu tiên bằng cách mở issue; không ai trả lời thì họ ít quay lại. Retention 3 tháng không đo được với 3 tuần dữ liệu, phản hồi 72 giờ thì đo trọn được.
- Issue tính vào: do người (không phải bot) mở, từ 03 đến 20/03 (để đủ 72 giờ quan sát).
- Phản hồi: comment đầu tiên trên issue (không tính comment trên PR) hoặc đóng issue, bởi người khác người mở, không phải bot.
- Repo `eligible`: ≥ 10 issue, ≥ 5 người mở khác nhau, không ai mở quá 50 % — để loại luồng issue tự động (upptime, crash report) mà lần chạy đầu đứng đầu bảng.
- Kết quả: 12.499 repo bị loại có IRR72 gộp chỉ 0,062, đúng giả thuyết đó là luồng tự động.

### 3.3. Dashboard: `dashboards/`

| File | Nội dung |
|---|---|
| `dashboards/README.md` | Danh sách 15 biểu đồ của 2 trang, mỗi biểu đồ đọc bảng nào, trả lời câu hỏi nào của đề |
| `build_dashboards.py` | Dựng lại 2 dashboard từ đầu qua REST API của Superset, rồi xuất `gh_dashboards.zip` |
| `check_dashboards.py` → `check_dashboards.txt` | Chạy truy vấn của từng biểu đồ (bỏ cache), đo thời gian: 0,1–0,5 s mỗi biểu đồ |

Vì sao dashboard đọc bảng gold mà không đọc silver: bảng gold nhỏ (đã tổng hợp sẵn), nên biểu đồ tải dưới 1 s; truy vấn quét silver mất 4–25 s.

### 3.4. E2 và E6: `jobs/experiments/scale_query.py`

- Truy vấn = logic A8 viết bằng Spark: đếm số người khác nhau theo (ngày, repo) → window 7 ngày trước theo repo → z-score; ghi `lake.exp.scale_out` bằng `CREATE OR REPLACE`, in số dòng + checksum.
- **E2** (`experiments/run_e2.sh`): 4 executor, cùng truy vấn, đổi khoảng ngày: 2 ngày / 9 ngày / 21 ngày.
- **E6** (`experiments/run_e6.sh`): lưu plan trước và sau AQE (`e6_base_plan.txt`, `e6_base_final_plan.txt`), đọc 3 Exchange, đo skew theo stage; thử biến thể `--variant prefilter` rồi đo lại.

## 4. Số liệu C phải nhớ

| Nội dung | Số | Nguồn |
|---|---|---|
| Gold | dựng 197 s với 4 executor; `repo_daily_activity` 20.853.404 dòng; `community_metric` 17.730 repo | `docs/data/gold_build.txt` |
| Truy vấn quét toàn bộ | 7 truy vấn: A1, A2, A3, A5, A5b, A7, A8c (đề yêu cầu ≥ 5); A2 đọc 117.726.613 dòng, 269 MB từ MinIO | `jobs/analytics/results/scan_summary.txt`, `timings.csv` |
| Thời gian | A1 22,2 s, A2 25,4 s, A7 5,7 s, A8 1,7 s, A9 1,4 s | `docs/analytics.md` bảng tóm tắt |
| Trino bộ nhớ | giới hạn 2 GB thì A1, A2 lỗi; nâng lên 8 GB | `docs/analytics.md` |
| IRR72 | trung vị 0,45 (p25 0,217, p75 0,668); giờ phản hồi trung vị 4,86; 6,3 % repo không phản hồi issue nào | `docs/analytics.md` A9 |
| Ví dụ IRR72 | dify 0,70 (1.045 issue); llvm 0,76; vscode 0,52; bolt.new 0,10 | `results/a09b_community_examples.txt` |
| Dashboard | 2 trang, 15 biểu đồ, 0,1–0,5 s mỗi biểu đồ | `dashboards/check_dashboards.txt` |
| E2 | 11,7M / 51,0M / 117,7M event: 4,91 / 10,96 / 27,61 s; throughput 2,38 / 4,65 / 4,26 M event/s; byte đọc 0,08 / 0,33 / 0,75 GiB | `experiments/results/e2.csv`, `e2_*_execs.txt` |
| E6 plan | 3 Exchange: (ngày, repo, actor) 139,9 MB; (ngày, repo) 82,4 MB; repo 118,2 MB; AQE gộp 200 partition còn 5/4/4 | `e6_base_final_plan.txt`, `e6_base_stages.txt` |
| E6 skew | task lâu nhất / trung vị tối đa 1,35 → không skew | `e6_base_stages.txt` |
| E6 biến thể | base 9,06 s; prefilter 13,58 s (đọc 2 lần: 78,2M dòng, 2 BatchScan) | `e6.csv`, `e6_prefilter_final_plan.txt` |

## 5. Lệnh C tự chạy để hiểu (trên máy A, Ubuntu, gốc repo)

Chuẩn bị: `docs/screenshots.md` mục 1 (bật Trino, định nghĩa hàm `trino`, port-forward Superset).

1. **Gold:** đọc `jobs/gold/build.py` cùng lúc với `trino --execute "SELECT * FROM lake.gold.daily_summary ORDER BY 1"` và `trino --execute "SELECT * FROM lake.gold.repo_growth_daily ORDER BY z DESC LIMIT 10"`.
2. **Từng phân tích:** `time trino < jobs/analytics/a01_volume_by_type.sql` … `a09b_…` (S22–S31, S63). Đối chiếu với file cùng tên trong `jobs/analytics/results/`. Chạy lần 2 nếu lần 1 chậm (cache lạnh).
3. **Bằng chứng quét lớn:** lệnh S32 (`EXPLAIN ANALYZE` của A2, thấy `Input: 117726613 rows`).
4. **Dashboard:** mở 2 trang (S33, S34), đổi bộ lọc thời gian, xem tooltip; `python3 dashboards/check_dashboards.py` (S35).
5. **E2, E6:** `column -s, -t < experiments/results/e2.csv`, `e6.csv`; `grep -n -A3 "^([0-9]*) Exchange" experiments/results/e6_base_final_plan.txt` (S57); mở History Server app `e6-base`, `e6-prefilter` tab SQL (S55, S58).

Không chạy lại `scripts/run_analytics.sh` (ghi đè `jobs/analytics/results/`), `run_e2.sh`, `run_e6.sh` (ghi đè CSV), hay `build_dashboards.py` (dựng lại dashboard) nếu không cần.

## 6. Kiểm chứng kết quả với GitHub

Việc này trả lời câu hỏi "kết quả có đúng với thực tế không?". Lấy 5–10 repo từ A4, A8, A8b, A8c và A9b, mở trang GitHub của từng repo, đối chiếu:
- repo có thật, mô tả khớp với kiểu hoạt động (ví dụ repo môn học ở A8c, AI agent ở A4);
- sao tăng hợp lý trong tháng 3/2025 (trang Stargazers, hoặc star-history), có thông báo ra mắt đúng ngày (typescript-go, openai-agents-python ngày 11/03);
- các đợt tràn issue (session-desktop ngày 20/03, Flowseal ngày 20/03), repo IRR72 = 0 (Kas-tle/java2bedrock.sh) có đúng là issue không được trả lời không.

Ghi `docs/data/analytics-check.md`: mỗi repo một dòng (repo, phân tích, số liệu của nhóm, thấy gì trên GitHub, khớp/không khớp, link). Đưa 2–3 ví dụ khớp vào mục 6.2 của báo cáo.

## 7. Ảnh C chụp

S22–S32 và S63 (mục 6.2), S33–S35 (mục 7), S39, S40 (8.2 E2), S55–S59 (8.6 E6). Ảnh History Server và biểu đồ không cần Trino. Lệnh, kết quả đúng và mục điền: `docs/screenshots.md`.

## 8. Mục báo cáo C phụ trách

1 Giới thiệu; 6.2 Phân tích A1–A9; 7 Dashboard; 8 (đoạn đầu: điều kiện đo chung); 8.2 E2; 8.6 E6; 9 Đánh giá, hạn chế và khác biệt so với đề; 10 Kết luận; Phụ lục B Truy vết số liệu; mục Phân công công việc.

Ghép bản cuối: chèn ảnh của cả nhóm vào đúng chỗ đánh dấu "Ảnh Sxx", cập nhật mục lục (Word: chuột phải mục lục → Update Field → Update entire table), kiểm tra mọi số trong báo cáo có trong Phụ lục B, xuất PDF.

## 9. Câu hỏi bảo vệ dự kiến

| Câu hỏi | Ý trả lời |
|---|---|
| Metric cộng đồng là gì, vì sao chọn? | IRR72: tỷ lệ issue do người mở được người khác phản hồi trong 72 giờ. Đo sức khoẻ cộng đồng từ góc nhìn người mới; đo trọn được trong 3 tuần dữ liệu. Có điều kiện `eligible` để loại luồng issue tự động |
| Truy vấn nào quét dữ liệu lớn? | 7 truy vấn quét toàn bộ 117,7M dòng `silver.events`: A1, A2, A3, A5, A5b, A7, A8c; bằng chứng `EXPLAIN ANALYZE` (`Input: 117726613 rows`) và `scan_summary.txt` |
| Vì sao A8 dùng z-score với baseline 7 ngày, không 8 tuần? | Dữ liệu chỉ 3 tuần; 7 ngày trước đủ để ra baseline và vẫn còn 14 ngày để xét. `+1` ở mẫu số tránh chia cho 0 với repo đang yên lặng. Hạn chế: 7 ngày đầu chỉ làm baseline, nên OpenManus (đỉnh 07/03) không có trong A8 |
| Đỉnh z của A8 phản ánh gì? | Phần lớn là đợt tăng sao trong 1 ngày (lên trang tin). A8c tách 2 tín hiệu: người gắn sao (sự chú ý bên ngoài) và người đóng góp (hoạt động phát triển, nhưng nhiễu bởi repo môn học); hai tín hiệu gần như không trùng nhau |
| Bot ảnh hưởng thế nào đến phân tích? | Bot 0,09 % actor nhưng 24 % event. Metric về người (A5, A8, A9, `human_actors`) bỏ bot; metric khối lượng (A1, A7) giữ nhưng có cột `bot_events` |
| Vì sao dashboard đọc bảng gold? | Gold đã tổng hợp sẵn và nhỏ, biểu đồ tải 0,1–0,5 s; truy vấn trên silver mất vài chục giây, không hợp để xem tương tác |
| `count(DISTINCT)` chính xác hay xấp xỉ? | A2 tính cả hai: `approx_distinct` (HyperLogLog, sai số chuẩn 2,3 %) lệch +2,1 % toàn kỳ, −3,9 % đến +4,4 % theo ngày. Chính xác tốn bộ nhớ hơn: A2 cần nâng giới hạn Trino lên 8 GB |
| E2: thời gian tăng thế nào theo dữ liệu? | Từ 50M trở lên gần tuyến tính (dữ liệu ×2,3, thời gian ×2,5, throughput 4,3–4,7 M event/s). Ở 11,7M chi phí cố định chiếm phần lớn nên throughput chỉ một nửa. Không tràn bộ nhớ vì định dạng cột chỉ đọc 5 cột (0,75 GiB cho 117,7M event) |
| E6: plan có gì, có skew không? | 3 shuffle: một cho `count(DISTINCT)`, một gom (ngày, repo), một cho window theo repo. Không skew vì trước mỗi Exchange có gom một phần, khoá shuffle có hàng triệu giá trị; AQE gộp 200 partition còn 4–5 |
| Thử tối ưu thì sao? | Lọc trước repo có thể vào kết quả rồi mới window: kết quả giống hệt nhưng chậm hơn (13,58 so với 9,06 s), vì Spark chép CTE vào 2 chỗ và quét dữ liệu 2 lần. Bài học: đọc plan trước khi tối ưu; phần tốn thật là quét và đếm distinct, và project đã tính sẵn ở gold |
| Kết quả có đúng thực tế không? | Kiểm chứng với GitHub (`docs/data/analytics-check.md`): typescript-go và openai-agents-python được công bố đúng 11/03; OpenManus bùng nổ đầu tháng 3/2025 |

## 10. Việc còn lại của C

1. Kiểm chứng GitHub (mục 6), ghi `docs/data/analytics-check.md`. Làm ngay được, không cần cụm.
2. Ngồi máy A chụp ảnh phần mình (mục 7). Ảnh cần Trino nên chụp trước khi A chạy Spark.
3. Rà mục báo cáo của mình (mục 8), làm 5–6 phút slide: kết quả A1–A9 chọn lọc, IRR72, dashboard, E2, E6, kết luận.
4. Ghép báo cáo bản cuối và slide của cả nhóm; dẫn 2–3 buổi tập demo, hỏi chéo theo danh sách câu hỏi trong 3 tài liệu.
5. Demo phần mình: chạy 2–3 truy vấn phân tích trên Trino (một truy vấn quét lớn kèm `EXPLAIN ANALYZE`), mở 2 dashboard, mở plan E6 trên History Server.

## 11. Đọc thêm

`docs/analytics.md` (toàn bộ), `dashboards/README.md`, `docs/experiments.md` mục E2, E6 và phần "Truy vấn dùng chung"; `docs/transformation-spec.md` mục 7; `docs/overview.md` mục 5 (khác biệt so với đề, cần cho mục 9 của báo cáo).
