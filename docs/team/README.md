# Phân công công việc nhóm (bản chia lại 10/12/2026)

Đề yêu cầu: *"Trong báo cáo cần ghi rõ phân công công việc của từng thành viên trong nhóm. Các nhóm có trách nhiệm hiểu rõ phần mình đã làm đưa vào báo cáo và trình bày."*

Vì vậy mỗi người phụ trách **trọn một mảng dọc** của hệ thống: hiểu thiết kế và code của mảng đó, tự chạy lại được, tự chụp ảnh, tự viết (hoặc rà và sửa) các mục báo cáo của mảng, tự làm slide và tự demo, tự trả lời câu hỏi khi bảo vệ. Ba mảng được chia sao cho khối lượng và điểm số gần bằng nhau.

Tài liệu chi tiết của từng người:
- [A – Hạ tầng, vận hành, mở rộng và chịu lỗi](A-ha-tang-mo-rong-chiu-loi.md)
- [B – Dữ liệu bán cấu trúc, lưu trữ và định dạng](B-du-lieu-luu-tru.md)
- [C – Phân tích, dashboard và tổng hợp](C-phan-tich-dashboard.md)

Mỗi tài liệu có cùng cấu trúc: phạm vi → luồng của mảng → từng file cần hiểu → số liệu cần nhớ (kèm file nguồn) → lệnh tự chạy → ảnh phụ trách → mục báo cáo phụ trách → câu hỏi bảo vệ → việc còn lại. Đọc tài liệu của mình thật kỹ, đọc lướt hai tài liệu kia để nắm chỗ nối giữa các mảng.

---

## 1. Bảng phân công

| | **A** | **B** | **C** |
|---|---|---|---|
| Mảng | Hạ tầng, vận hành, mở rộng và chịu lỗi | Dữ liệu bán cấu trúc, lưu trữ và định dạng | Phân tích, dashboard và tổng hợp |
| Tiêu chí chấm chính (trọng số của đề) | Kiến trúc và triển khai (15); Khả năng mở rộng và chịu lỗi (15) | Xử lý dữ liệu bán cấu trúc (15); Lưu trữ và schema (15, phần thiết kế bảng); Thí nghiệm định dạng lưu trữ (15) | Phân tích (15); Dashboard (5); Báo cáo (5); phần quy mô dữ liệu và execution plan của tiêu chí mở rộng |
| Thành phần hệ thống | Cụm k3d, MinIO, Postgres (catalog Iceberg), Spark Operator, image Spark, Trino, Superset (cài đặt), History Server; downloader và tầng raw; cơ chế chạy job (`submit.sh`, `backfill.sh`, `lake.ops.job_runs`); snapshot và chạy lại an toàn | Event schema; bronze, silver, 6 bảng typed; chiến lược trường chung/trường riêng; partition và sắp xếp; chất lượng dữ liệu | Bảng gold; truy vấn A1–A9, A8c/A8d; metric cộng đồng IRR72; dashboard Superset; truy vấn dùng chung cho E2, E4–E6 |
| Thí nghiệm | E4, E4b (scale-out), E5, E5b (lỗi), Trino 1 pod vs 2 worker | E1 (JSON vs Parquet vs Iceberg), E3 (partitioning) | E2 (quy mô dữ liệu), E6 (execution plan) |
| Mục báo cáo | 2; 3.2; 4.4; 6.1; 8.4; 8.5; 8.7; Phụ lục A | 3.1; 4.1–4.3; 5; 8.1; 8.3 | 1; 6.2; 7; 8 (đầu mục); 8.2; 8.6; 9; 10; Phụ lục B; ghép bản cuối |
| Ảnh (`docs/screenshots.md`) | S01–S08, S14, S17–S21, S44–S54, S60–S62 | S09–S13, S15, S16, S36–S38, S41–S43 | S22–S35, S39, S40, S55–S59, S63 |
| Việc thực hành còn lại | Giữ cụm chạy ổn định khi cả nhóm chụp ảnh/demo; sửa README theo ghi chú của B; demo phần kill executor | Dựng lại cụm theo README trên máy B với 1 ngày dữ liệu, tự chạy bronze/silver/typed và kiểm tra (`docs/repro-notes.md`) | Kiểm chứng kết quả phân tích với trang GitHub (`docs/data/analytics-check.md`); ghép báo cáo và slide; dẫn tập demo |
| Slide (15–20 phút tổng) | 5–6 phút: kiến trúc, ingestion, mở rộng, lỗi | 5–6 phút: schema, bronze/silver, chất lượng, E1, E3 | 5–6 phút: phân tích, metric cộng đồng, dashboard, E2, E6, kết luận |

Phần đọc thêm bắt buộc cho cả ba người: `docs/overview.md` (khoảng 20 phút), mục 7 "Câu hỏi dễ gặp khi bảo vệ".

## 2. Vì sao chia như vậy

- **Theo luồng dữ liệu:** A lo "đường ống" (dữ liệu vào, cụm, job chạy được và chịu lỗi), B lo "dữ liệu nằm thế nào" (schema, bảng, định dạng, chất lượng), C lo "dữ liệu nói gì" (phân tích, dashboard, kết luận). Chỗ nối giữa các mảng rõ ràng: A giao raw trong MinIO và cơ chế chạy job; B giao bảng silver; C dùng silver để làm gold, phân tích và dashboard.
- **Theo tiêu chí chấm:** mỗi người gánh khoảng 30–35 điểm trên 100. B có 3 tiêu chí 15 điểm nhưng phần "lưu trữ và schema" chia với A (A giữ catalog, snapshot, chạy lại an toàn). C ít điểm kỹ thuật hơn một chút nhưng gánh phần ghép báo cáo, slide và kiểm chứng kết quả.
- **Theo khối lượng còn lại:** mỗi người khoảng 6–8 giờ (mục 4).

## 3. Làm thế nào để cả ba cùng "làm thật" khi chỉ có một cụm

Cụm chính chạy trên máy A, vì 3 máy không chung mạng LAN và mọi số đo thí nghiệm phải cùng điều kiện. Không chia dữ liệu ra 3 máy. Cách để mỗi người tự tay làm phần mình:

1. **Tự chạy lại trên cụm chính.** Mỗi người ngồi máy A (trực tiếp, hoặc điều khiển từ xa qua Chrome Remote Desktop / AnyDesk) và tự gõ các lệnh của mảng mình theo tài liệu riêng: vừa để hiểu, vừa để chụp ảnh của mình. Không lệnh nào trong tài liệu ghi đè số liệu đã dùng trong báo cáo (lệnh nào có ghi thì đã ghi rõ ra file khác).
2. **Tự chụp ảnh của mảng mình** theo `docs/screenshots.md`. Ảnh lưu `docs/screenshots/Sxx.png`.
3. **B dựng lại cả hệ thống trên máy B** với 1 ngày dữ liệu (2025-03-12) theo README: đây vừa là bằng chứng tái lập, vừa là lần B tự chạy toàn bộ code bronze/silver/typed của mình. C có thể dùng cụm của B để thử các truy vấn phân tích trên 1 ngày.
4. **Tự rà và sửa mục báo cáo của mình** trong file Word: đọc từng câu, đối chiếu từng con số với file nguồn ghi trong tài liệu riêng, sửa câu chữ cho đúng ý mình hiểu. C ghép bản cuối.
5. **Tự demo và tự trả lời câu hỏi** về mảng của mình. Khi tập demo, người khác đóng vai giảng viên hỏi theo danh sách câu hỏi ở cuối mỗi tài liệu.
6. **Làm việc qua Git:** mỗi người một nhánh (`a/...`, `b/...`, `c/...`), gộp vào `main` qua pull request; người phụ trách mảng nào duyệt PR đụng vào mảng đó.

## 4. Lịch còn lại

| Buổi | A | B | C |
|---|---|---|---|
| 1 | Đọc tài liệu A; bật cụm; chụp S01–S08, S14, S17–S21 | Đọc tài liệu B; bắt đầu dựng lại cụm trên máy B (README bước 1–7, phần lớn là chờ tải image) | Đọc tài liệu C; kiểm chứng GitHub (`analytics-check.md`) |
| 2 | Chụp S44–S54, S60–S62 (có chạy Spark, mỗi ảnh vài phút); rà mục 2, 3.2, 4.4, 6.1, 8.4, 8.5, 8.7 | Ngồi máy A chụp S09–S13, S15, S16, S36–S38, S41–S43; tiếp README bước 8–10 trên máy B; ghi `repro-notes.md` | Ngồi máy A chụp S22–S35, S39, S40, S55–S59, S63; rà mục 1, 6.2, 7, 8.2, 8.6 |
| 3 | Sửa README theo `repro-notes.md`; slide phần A | Rà mục 3.1, 4.1–4.3, 5, 8.1, 8.3; slide phần B | Ghép ảnh vào báo cáo, ghép slide; rà mục 9, 10, Phụ lục B |
| 4 | Tập demo cả nhóm 2–3 lần, hỏi chéo theo danh sách câu hỏi | | (C dẫn buổi tập) |

Thứ tự trong buổi 2 trên máy A: chỉ một người dùng cụm tại một thời điểm, vì Spark và Trino không chạy cùng lúc. Gợi ý: C chụp các ảnh cần Trino trước, sau đó A chạy các ảnh có Spark, B xen vào lúc Trino đang bật.

## 5. Quy ước chung

- Không bao giờ sửa hoặc xoá object trong `gharchive-raw`.
- Mọi con số đưa vào báo cáo và slide phải truy được về một file trong `experiments/results/`, `jobs/analytics/results/` hoặc `docs/`. Không gõ tay số mới.
- Thí nghiệm báo trung vị của 3 lần chạy; nói rõ điều này khi trình bày.
- Mật khẩu chỉ nằm trong `.env` trên máy A (và máy B sau khi B tự sinh); không chụp ảnh, không gửi qua chat.
- Trước khi chạy lệnh có Spark trên máy A, báo cho người đang dùng Trino/Superset.
