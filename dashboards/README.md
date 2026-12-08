# Dashboard Superset

| File | Nội dung |
|---|---|
| `gh_dashboards.zip` | Export của 2 dashboard (database, dataset, chart, dashboard). `infra/superset/install.sh` import file này |
| `build_dashboards.py` | Dựng lại 2 dashboard từ đầu qua REST API rồi ghi lại `gh_dashboards.zip`. Định nghĩa mọi biểu đồ nằm ở đây |
| `check_dashboards.py` | Chạy truy vấn của từng biểu đồ (bỏ qua cache) và đo thời gian, chạy 1 truy vấn trên silver qua SQL Lab |
| `check_dashboards.txt` | Kết quả lần kiểm tra gần nhất (05/12/2026, dữ liệu 21 ngày) |

Cài và mở: `README.md` ở gốc repo, mục Dashboard. Mọi lệnh dưới đây chạy ở gốc repo, trong Ubuntu, khi đang mở `kubectl -n serving port-forward svc/superset 8088:8088`.

## Hai trang

**GH Archive – Tổng quan** (`/superset/dashboard/gh-overview/`)

| Biểu đồ | Dữ liệu | Phân tích của đề |
|---|---|---|
| Tổng số event; Tỷ lệ event của bot; Số repo hoạt động trung bình mỗi ngày | `gold.daily_summary` | volume, repo hoạt động |
| Event theo ngày (tổng và bot) | `gold.daily_summary` | volume theo thời gian |
| Repo hoạt động và actor (người) theo ngày | `gold.daily_summary` | repo hoạt động, unique contributors |
| Event theo loại (21 ngày) | `gold.event_type_hourly` | volume theo event type |
| Event theo giờ trong ngày (UTC); Event theo giờ, từng loại | `gold.event_type_hourly` | phân bố theo thời gian, mẫu Push/Issue/PR/Fork |

**GH Archive – Repo tăng nhanh & cộng đồng** (`/superset/dashboard/gh-growth/`)

| Biểu đồ | Dữ liệu | Phân tích của đề |
|---|---|---|
| Số repo có ngày z ≥ 10; bảng Repo tăng nhanh bất thường | dataset SQL `v_growth_peak` (ngày đỉnh của mỗi repo, cùng định nghĩa A8) | repo tăng nhanh bất thường |
| Quỹ đạo của 8 repo có z cao nhất | dataset SQL `v_growth_trajectory` | quỹ đạo tăng trưởng repo |
| Số repo đủ điều kiện; IRR72 gộp; Phân bố IRR72; Cộng đồng lớn nhất theo số issue | `gold.community_metric`, dataset SQL `v_irr72_hist` | metric cộng đồng tự định nghĩa (A9) |

Số trên dashboard khớp với kết quả phân tích: 117.726.613 event; 5.231 repo đủ điều kiện và IRR72 gộp 0,427 như `jobs/analytics/results/a09_community_metric.txt`.

## Ảnh chụp cho báo cáo

| # | Làm gì | Kết quả đúng trông thế nào | Điền vào |
|---|---|---|---|
| 1 | Mở `http://localhost:8088/superset/dashboard/gh-overview/`, đăng nhập `admin` (mật khẩu `SUPERSET_ADMIN_PASSWORD` trong `.env`), chờ mọi biểu đồ tải xong, chụp cả trang | 3 ô số lớn (117.7M event, khoảng 24% event của bot, khoảng 993k repo/ngày), 2 đường theo ngày, cột theo loại event (PushEvent dài nhất), cột theo giờ, đường theo giờ của 6 loại event | Mục Dashboard, trang Tổng quan |
| 2 | Mở `http://localhost:8088/superset/dashboard/gh-growth/`, chụp cả trang (cuộn và chụp 2 lần nếu dài) | Ô số 5.231 repo, IRR72 42,7%, 1.903 repo; bảng đứng đầu là `suitenumerique/docs` (z 541,3); 8 đường quỹ đạo có đỉnh nhọn; cột phân bố IRR72 | Mục Dashboard, trang Repo tăng nhanh; có thể dùng lại ở phần phân tích A8, A9 |
| 3 | Terminal: `python3 dashboards/check_dashboards.py` | 15 dòng biểu đồ, mỗi dòng `seconds` dưới 1; dòng cuối `SQL Lab on silver: rows=15` | Mục Dashboard, đoạn "biểu đồ tải trong vài giây" |
| 4 | Trong Superset: menu SQL → SQL Lab, chọn database `Trino lake`, chạy `SELECT event_type, count(*) FROM lake.silver.events WHERE event_date = DATE '2025-03-23' GROUP BY 1 ORDER BY 2 DESC` | Bảng 15 dòng, PushEvent đầu tiên (3.377.125) | Mục Serving (Trino truy vấn được silver từ Superset) |
