# Phân công công việc nhóm

Thư mục này có hai phần khác nhau, đừng nhầm:

1. **Phân công theo mảng (mục 1–2):** đây là bảng phân công ghi trong báo cáo (mục 11). Mỗi người phụ trách **hiểu và trình bày** một mảng của hệ thống: đọc tài liệu riêng của mình để nắm thiết kế, code, số liệu, và trả lời được câu hỏi về mảng đó khi bảo vệ.
2. **Việc thực tế còn lại (mục 3):** ai làm gì từ giờ đến lúc nộp. Phần này giữ như kế hoạch ban đầu; riêng ảnh chụp do A chụp toàn bộ.

Tài liệu đọc hiểu của từng người:
- [A – Hạ tầng, vận hành, mở rộng và chịu lỗi](A-ha-tang-mo-rong-chiu-loi.md)
- [B – Dữ liệu bán cấu trúc, lưu trữ và định dạng](B-du-lieu-luu-tru.md)
- [C – Phân tích, dashboard và tổng hợp](C-phan-tich-dashboard.md)

Mỗi tài liệu có cùng cấu trúc: phạm vi → luồng của mảng → từng file cần hiểu → số liệu cần nhớ (kèm file nguồn) → lệnh chạy để hiểu → ảnh minh hoạ của mảng → mục báo cáo của mảng → câu hỏi bảo vệ → việc thực tế của người đó. Đọc tài liệu của mình thật kỹ, đọc lướt hai tài liệu kia để nắm chỗ nối giữa các mảng.

---

## 1. Phân công theo mảng (dùng trong báo cáo và khi trình bày)

| | **A** | **B** | **C** |
|---|---|---|---|
| Mảng | Hạ tầng, vận hành, mở rộng và chịu lỗi | Dữ liệu bán cấu trúc, lưu trữ và định dạng | Phân tích, dashboard và tổng hợp |
| Tiêu chí chấm chính (trọng số của đề) | Kiến trúc và triển khai (15); Khả năng mở rộng và chịu lỗi (15) | Xử lý dữ liệu bán cấu trúc (15); Lưu trữ và schema (15, phần thiết kế bảng); Thí nghiệm định dạng lưu trữ (15) | Phân tích (15); Dashboard (5); Báo cáo (5); phần quy mô dữ liệu và execution plan của tiêu chí mở rộng |
| Thành phần hệ thống | Cụm k3d, MinIO, Postgres (catalog Iceberg), Spark Operator, image Spark, Trino, Superset (cài đặt), History Server; downloader và tầng raw; cơ chế chạy job (`submit.sh`, `backfill.sh`, `lake.ops.job_runs`); snapshot và chạy lại an toàn | Event schema; bronze, silver, 6 bảng typed; chiến lược trường chung/trường riêng; partition và sắp xếp; chất lượng dữ liệu | Bảng gold; truy vấn A1–A9, A8c/A8d; metric cộng đồng IRR72; dashboard Superset; truy vấn dùng chung cho E2, E4–E6 |
| Thí nghiệm | E4, E4b (scale-out), E5, E5b (lỗi), Trino 1 pod vs 2 worker | E1 (JSON vs Parquet vs Iceberg), E3 (partitioning) | E2 (quy mô dữ liệu), E6 (execution plan) |
| Mục báo cáo | 2; 3.2; 4.4; 6.1; 8.4; 8.5; 8.7; Phụ lục A | 3.1; 4.1–4.3; 5; 8.1; 8.3 | 1; 6.2; 7; 8 (đầu mục); 8.2; 8.6; 9; 10; Phụ lục B |
| Phần trình bày (15–20 phút tổng) | 5–6 phút: kiến trúc, ingestion, mở rộng, lỗi | 5–6 phút: schema, bronze/silver, chất lượng, E1, E3 | 5–6 phút: phân tích, metric cộng đồng, dashboard, E2, E6, kết luận |

Phần đọc thêm cho cả ba người: `docs/overview.md` (khoảng 20 phút), mục 7 "Câu hỏi dễ gặp khi bảo vệ".

## 2. Vì sao chia mảng như vậy

- **Theo luồng dữ liệu:** A lo "đường ống" (dữ liệu vào, cụm, job chạy được và chịu lỗi), B lo "dữ liệu nằm thế nào" (schema, bảng, định dạng, chất lượng), C lo "dữ liệu nói gì" (phân tích, dashboard, kết luận). Chỗ nối giữa các mảng rõ ràng: A giao raw trong MinIO và cơ chế chạy job; B giao bảng silver; C dùng silver để làm gold, phân tích và dashboard.
- **Theo tiêu chí chấm:** mỗi người gánh khoảng 30–35 điểm trên 100. B có 3 tiêu chí 15 điểm nhưng phần "lưu trữ và schema" chia với A (A giữ catalog, snapshot, chạy lại an toàn).

## 3. Việc thực tế còn lại

Cụm chính chạy trên máy A, vì 3 máy không chung mạng LAN và mọi số đo thí nghiệm phải cùng điều kiện. Mọi lần chạy trên toàn bộ dữ liệu, mọi số đo và toàn bộ ảnh chụp đều làm trên máy A.

| Người | Việc | Phụ thuộc |
|---|---|---|
| A | Chụp toàn bộ ảnh S01–S63 theo `docs/screenshots.md`, lưu `docs/screenshots/` | Cụm đang chạy |
| A | Soạn kịch bản demo theo từng phần của đề; chốt cách demo "nạp ngày mới" mà không làm đổi số liệu trong báo cáo | — |
| A | Ghép ảnh vào báo cáo Word; rà mọi số liệu đều truy được về `experiments/results/` hoặc `docs/` | Ảnh, kiểm chứng của B |
| A | Sửa `README.md` theo `docs/repro-notes.md` của C | Ghi chú của C |
| B | Kiểm chứng kết quả phân tích với trang GitHub, ghi `docs/data/analytics-check.md` (hướng dẫn: `B-du-lieu-luu-tru.md` mục 9) | Đã có kết quả trong `jobs/analytics/results/` |
| B | Đọc soát báo cáo Word: câu chữ, số liệu khớp với file nguồn | Báo cáo đã ghép ảnh |
| C | Dựng lại cụm theo README trên máy C với 1 ngày dữ liệu (bài kiểm tra tái lập), ghi chỗ vấp vào `docs/repro-notes.md` (hướng dẫn: `C-phan-tich-dashboard.md` mục 10) | — |
| C | Slide 15–20 phút, chia theo 3 phần trình bày ở mục 1 | Ảnh, số liệu |
| C | Dẫn cả nhóm tập demo 2–3 lần, hỏi chéo theo danh sách câu hỏi trong 3 tài liệu | Kịch bản demo của A |
| Cả 3 | Đọc kỹ tài liệu mảng của mình; khi tập demo, tự gõ lệnh và trình bày phần của mình | Kịch bản demo |
| A | Sau khi chụp xong: dọn bảng `lake.exp.*` và Parquet của E1 trong MinIO (hỏi nhóm trước); xoá nhánh local `backup/before-cleanup` | Ảnh đã chụp đủ |

Đường găng: **ảnh của A + kiểm chứng của B → báo cáo**; **kịch bản demo của A → tập demo do C dẫn**. Việc của B (kiểm chứng GitHub) và C (dựng lại cụm) làm được ngay, không chờ ai.

## 4. Quy ước chung

- Không bao giờ sửa hoặc xoá object trong `gharchive-raw`.
- Mọi con số đưa vào báo cáo và slide phải truy được về một file trong `experiments/results/`, `jobs/analytics/results/` hoặc `docs/`. Không gõ tay số mới.
- Thí nghiệm báo trung vị của 3 lần chạy; nói rõ điều này khi trình bày.
- Mật khẩu chỉ nằm trong `.env` trên máy A (và máy C sau khi C tự sinh); không chụp ảnh, không gửi qua chat.
- B, C làm trên nhánh riêng (`b/...`, `c/...`), gộp vào `main` qua pull request; A duyệt.
