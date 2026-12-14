# Kết quả phân tích A1–A9

Dữ liệu: `lake.silver.*` và `lake.gold.*`, gồm 21 ngày từ 2025-03-03 đến 2025-03-23. Tổng cộng 117.726.613 event sau khi bỏ dòng trùng.
Chạy lần cuối ngày 02/12/2026 trên Trino 476 (1 pod, mỗi truy vấn tối đa 8 GB).

Cách chạy lại:
- Toàn bộ: `EXPLAIN=1 bash scripts/run_analytics.sh`. Lệnh này chạy hết các truy vấn và ghi kết quả vào `jobs/analytics/results/`.
- Một truy vấn (khi demo hoặc chụp ảnh):
  ```bash
  kubectl -n serving exec -i deploy/trino-coordinator -- trino --output-format=ALIGNED < jobs/analytics/a07_time_distribution.sql
  ```

Bảng gold do `jobs/gold/build.py` tạo, mất 197 s với 4 executor (`docs/data/gold_build.txt`).
Thời gian từng truy vấn nằm ở `jobs/analytics/results/timings.csv`. File này còn giữ các dòng của những lần chạy lỗi; bảng dưới đây lấy lần chạy cuối (02/12/2026, 00:46–00:48). Số dòng và byte mỗi truy vấn đọc nằm ở `jobs/analytics/results/scan_summary.txt`.

## Tóm tắt

| # | File SQL | Nguồn | Quét toàn bộ 117,7M event? | Thời gian |
|---|---|---|---|---|
| A1 | `a01_volume_by_type.sql` | silver.events | có (4,92 GB sau giải nén, 625 MB đọc từ MinIO) | 22,2 s |
| A2 | `a02_unique_contributors.sql` | silver.events | có (2,19 GB / 269 MB) | 25,4 s |
| A3 | `a03_pr_outcomes.sql` | pull_request_events + silver.events | có (3,93 GB / 505 MB) | 3,2 s |
| A4 | `a04_growth_trajectory.sql` | gold.repo_daily_activity (20,9M dòng) | không | 5,0 s |
| A5 | `a05_contributor_concentration.sql`, `a05b_…` | silver.events | có (4,70 GB / 359 MB) | 9,1 s / 8,1 s |
| A6 | `a06_issue_pr_relation.sql` | issues / PR / issue_comment + gold | không (đọc 3 bảng typed) | 3,7 s |
| A7 | `a07_time_distribution.sql` | silver.events | có (1,97 GB / 534 MB) | 5,7 s |
| A8 | `a08_fast_growing_repos.sql`, `a08b_…` | gold.repo_growth_daily | không | 1,7 s / 1,1 s |
| A8c | `a08c_growth_by_signal.sql` (thêm 10/12/2026) | silver.events | có (9,05 GB / 771 MB) | 18 s |
| A9 | `a09_community_metric.sql`, `a09b_…` | gold.community_metric | không | 1,4 s / 1,1 s |

Có 7 truy vấn quét toàn bộ dữ liệu: A1, A2, A3, A5, A5b, A7 và A8c. Đề yêu cầu ít nhất 5.

Thời gian trên là lúc dữ liệu đã nằm sẵn trong page cache của MinIO. A1 và A2 chậm nhất vì phải tính `count(DISTINCT)` chính xác trên vài triệu repo và actor.

Lần đầu chạy với giới hạn 2 GB, A1 và A2 bị lỗi `exceeded per-node memory limit`. A2 còn làm pod Trino bị OOM-kill. Vì vậy giới hạn được nâng lên 8 GB (`infra/trino/values.yaml`).

## A1. Khối lượng event theo loại và repo hoạt động

| Tuần (bắt đầu thứ Hai) | Event | Repo hoạt động | Push | Create | PR | Watch (sao) | IssueComment |
|---|---|---|---|---|---|---|---|
| 2025-03-03 | 39.099.563 | 3.956.191 | 65,0 % | 11,2 % | 6,4 % | 4,2 % | 3,7 % |
| 2025-03-10 | 39.731.212 | 4.033.131 | 64,9 % | 11,2 % | 6,4 % | 4,2 % | 3,8 % |
| 2025-03-17 | 38.895.838 | 4.080.972 | 64,5 % | 11,6 % | 6,4 % | 4,0 % | 3,8 % |

- PushEvent chiếm khoảng 2/3 tổng số event. Tỷ lệ của 14 loại event còn lại gần như không đổi giữa các tuần.
- Số repo hoạt động mỗi tuần khoảng 4 triệu và tăng nhẹ: +1,9 % rồi +1,2 %.

## A2. Số contributor khác nhau

- Trong 21 ngày có **5.440.986** actor khác nhau. Trong đó 4.829 là bot, chỉ chiếm 0,09 % số actor nhưng sinh ra **24,0 % số event**.
  - Bot được nhận biết qua login kết thúc bằng `[bot]`.
- Ngày thường có 0,77–0,86 triệu actor, cuối tuần chỉ còn khoảng 0,60 triệu.
- So với số đếm chính xác, `approx_distinct` (HyperLogLog, sai số chuẩn 2,3 %) lệch +2,1 % trên toàn kỳ. Theo từng ngày, mức lệch nằm trong khoảng −3,9 % đến +4,4 %.

## A3. Mẫu Push / Issue / PR / Fork

| Tuần | PR mở | Merge | Đóng không merge | Tỷ lệ merge | Push / PR mở |
|---|---|---|---|---|---|
| 03-03 | 1.277.650 | 895.094 | 301.382 | 74,8 % | 19,9 |
| 03-10 | 1.310.999 | 917.438 | 295.578 | 75,6 % | 19,7 |
| 03-17 | 1.282.239 | 923.397 | 280.978 | 76,7 % | 19,6 |

- Khoảng 3/4 số PR được đóng là merge.
- Cứ mỗi PR mở thì có khoảng 20 lần push. Phần lớn push đi thẳng vào nhánh, không qua PR.
- Mỗi PR mở đi kèm 0,5 event issue và 0,3 fork.

## A4. Quỹ đạo tăng trưởng (10 repo nhiều sao nhất)

Số sao tích luỹ đến 2025-03-23:

| Repo | Sao | Fork |
|---|---|---|
| mannaandpoem/OpenManus | 36.040 | 5.894 |
| microsoft/typescript-go | 16.367 | 495 |
| codecrafters-io/build-your-own-x | 15.949 | 1.553 |
| unionlabs/union | 15.036 | 425 |
| camel-ai/owl | 12.409 | 1.419 |
| browser-use/browser-use | 11.407 | 1.268 |
| modelcontextprotocol/servers | 10.617 | 1.054 |
| lynx-family/lynx | 9.765 | 314 |
| punkpeye/awesome-mcp-servers | 9.313 | 550 |
| virattt/ai-hedge-fund | 9.256 | 1.482 |

- Có 6/10 repo thuộc nhóm AI agent / MCP: OpenManus, owl, browser-use, MCP servers, awesome-mcp-servers và ai-hedge-fund.
- OpenManus xuất hiện ngày 06/03 với 66 sao, rồi nhận 9.986 sao chỉ trong ngày 07/03. Đây là quỹ đạo "bùng nổ rồi giảm dần".
- build-your-own-x là repo lâu năm, tăng đều mỗi ngày.

## A5. Mức tập trung contributor

Cách tính:
- Chỉ đếm event đóng góp: push, PR, review, issue, comment. Không tính sao, fork, create/delete.
- Chỉ tính người, bỏ bot.
- Chỉ xét repo có ít nhất 20 contributor, gồm 6.306 repo.

| Số contributor | Repo | Gini trung vị | Thị phần người đứng đầu (trung vị) | % repo có 1 người ≥ 50 % |
|---|---|---|---|---|
| 20–49 | 4.655 | 0,655 | 0,329 | 22,3 % |
| 50–99 | 1.061 | 0,713 | 0,274 | 13,9 % |
| 100–499 | 555 | 0,732 | 0,198 | 7,2 % |
| 500+ | 35 | 0,763 | 0,157 | 2,9 % |

- Repo càng lớn thì người đứng đầu chiếm phần càng nhỏ. Tuy vậy Gini lại tăng: phần lớn đóng góp vẫn dồn vào một nhóm lõi, còn rất nhiều người chỉ đóng góp 1–2 lần.
  - Ví dụ: pytorch/pytorch có Gini 0,87, NixOS/nixpkgs 0,835 (`a05b`).
- Ngoại lệ là digitalinnovationone/dio-lab-open-source, có Gini 0,315. Đây là repo bài tập: mỗi người chỉ gửi 1 PR.
- Lần chạy đầu tính cả sao và fork, nên các repo nổi tiếng có top1_share ≈ 0. Kết quả đó sai và đã được sửa.

## A6. Quan hệ issue ↔ PR

- Trong kỳ có 1.163.267 issue mở và 3.870.888 PR mở, tức **3,3 PR cho mỗi issue**.
  - Tính riêng 7.731 repo có ít nhất 10 issue và ít nhất 10 PR, trung vị là 1,21 PR mỗi issue.
- Có 751.688 issue được đóng trong kỳ.
  - Thời gian từ lúc tạo đến lúc đóng: trung vị **68,9 giờ**, p90 là 5.395 giờ (khoảng 225 ngày).
  - Chỉ 62,6 % số issue này được tạo trong kỳ; phần còn lại là issue cũ. Vì vậy p90 phản ánh việc dọn issue tồn đọng.
- Trong 4.437.285 comment, **62,7 % nằm trên PR**. Thảo luận diễn ra trên PR nhiều hơn trên issue.

## A7. Phân bố theo thời gian (giờ UTC × thứ)

- Đỉnh là 12:00 UTC, khoảng 286–292 nghìn event/giờ vào ngày thường. Ban đêm, từ 22:00 đến 05:00 UTC, chỉ còn khoảng 200–240 nghìn.
- Cuối tuần chỉ bằng **76–92 %** ngày thường.
  - Giảm mạnh nhất lúc 08–11 UTC (0,76–0,79), là giờ làm việc ở châu Âu.
  - Giảm ít nhất lúc 12 UTC (0,92). Đỉnh 12:00 có cả cuối tuần, nhiều khả năng do các tác vụ hẹn giờ (cron 12:00) chứ không phải người.

## A8. Repo tăng hoạt động bất thường

Cách tính:
- Với mỗi repo và mỗi ngày, x là số actor khác nhau (không tính bot).
- Baseline là 7 ngày trước đó; ngày không có hoạt động tính là 0.
- z = (x − mean) / (std + 1). Chỉ xét ngày có đủ 7 ngày baseline phía trước (từ 10/03 đến 23/03) và có x ≥ 10.
- Repo hoàn toàn không có hoạt động trong 7 ngày trước được tách thành danh sách riêng (A8b).
- Lý do đổi so với tài liệu gốc (baseline 8 tuần): dữ liệu chỉ có 3 tuần.

Kết quả chính:
- Hầu hết đỉnh z là **đợt tăng sao trong 1 ngày**. Ví dụ: suitenumerique/docs ngày 16/03 có 2.195 actor so với baseline 6,1, trong đó 2.176 là sao (z = 541). kern/filepizza và ocrmypdf/OCRmyPDF cũng vậy. Kiểu đợt tăng này khớp với việc repo lên trang tin hoặc mạng xã hội.
- session-foundation/session-desktop ngày 20/03 có 983 event "mở issue" trong 1 ngày. Kiểm chứng (`docs/data/analytics-check.md`) cho thấy đây **không phải đợt mở issue hàng loạt** mà là đợt chuyển issue khi Session dời repo từ `oxen-io` sang `session-foundation`: issue tạo từ 12/2018 đến 11/03/2025, GH Archive ghi lại thành `opened`. Đỉnh z này là nhiễu của dữ liệu.
- A8b (repo mới nổi): microsoft/typescript-go và openai/openai-agents-python cùng nổi ngày 11/03. Đúng hôm đó hai dự án được công bố, nên đây là một cách kiểm chứng bên ngoài. ai-dynamo/dynamo nổi ngày 18/03, đúng ngày NVIDIA công bố Dynamo.
- Đỉnh sao của suitenumerique/docs, kern/filepizza, ZachGoldberg/Startup-CTO-Handbook, Devolutions/IronRDP khớp với bài lên Hacker News đúng ngày. Hai repo "bot giao dịch" nhận sao từ hàng trăm tài khoản trong khi chỉ một người push (vj013il/abyss-trader-pro, othmerinqw/Solana_Trading_Mev-Bot) nay đã bị xoá: dấu hiệu sao ảo.
- Hạn chế: 7 ngày đầu (03–09/03) chỉ dùng làm baseline. Vì vậy OpenManus, với đỉnh 07/03, không xuất hiện trong A8.

### A8c. Tách theo loại hoạt động: người đóng góp và người gắn sao (thêm 10/12/2026)

Vì A8 đếm mọi loại event, đỉnh z của A8 phần lớn là đợt tăng sao. A8c tính cùng công thức z, nhưng tách riêng 2 tín hiệu:
- **Người đóng góp:** actor (không tính bot) có push, mở, review hoặc bình luận PR, mở hoặc bình luận issue.
- **Người gắn sao:** actor (không tính bot) có `WatchEvent`.

Baseline vẫn là 7 ngày trước, chỉ xét ngày có giá trị ≥ 10, và repo phải có hoạt động cùng loại trong 7 ngày trước (như A8; repo mới nổi thuộc A8b). A8c quét thẳng `silver.events` một lần (117,7M dòng, 771 MB đọc từ MinIO, 18 s), không dùng bảng gold. Kết quả: `results/a08c_growth_by_signal.txt`, top 15 mỗi tín hiệu. Thành phần loại event của một số repo ở dưới: `a08d_contributor_examples.sql` (kết quả `results/a08d_contributor_examples.txt`).

Kết quả chính:
- **Theo người gắn sao:** 14/15 repo đã có trong top 25 của A8 (suitenumerique/docs z = 911, kern/filepizza, Devolutions/IronRDP, ocrmypdf/OCRmyPDF…). A8 thực chất đang xếp hạng các đợt tăng sao.
- **Theo người đóng góp:** chỉ 1/15 repo có trong top 25 của A8 (session-foundation/session-desktop, z = 140 với 354 người, gần như toàn là mở issue; thực chất là issue chuyển repo, xem A8). Danh sách này gồm 2 nhóm:
  - **Repo môn học, bài tập lớp:** csuet/AdvProg_AY2425, woowacourse/java-janggi, nowshadcv/OOP-LAB-2024-2026-Batch, CCTC-CCS-PROG-I-2024-2025/BSIT-I-A… Nhiều sinh viên cùng nộp bài bằng PR trong một ngày, ví dụ csuet/AdvProg_AY2425 ngày 12/03 có 69 người mở PR, woowacourse/java-janggi ngày 20/03 có 71 người.
  - **Đợt người dùng vào bình luận issue:** Flowseal/zapret-discord-youtube ngày 20/03 có 319 người bình luận issue (930 bình luận), ValveSoftware/csgo-osx-linux và home-assistant/operating-system cũng vậy. Thường là khi một bản cập nhật gây lỗi cho nhiều người dùng.
- **Hai tín hiệu gần như tách biệt.** Repo tăng sao mạnh hầu như không có thêm người đóng góp trong cùng ngày (cột `other_value` chỉ 0–11). Repo tăng người đóng góp phần lớn có 0–6 người gắn sao; ngoại lệ là Flowseal (77) và home-assistant/operating-system (19).
- **Hệ quả cho câu hỏi "repo có hoạt động thay đổi nhanh":** phải nói rõ thay đổi về mặt nào. Tăng sao phản ánh sự chú ý từ bên ngoài. Tăng người đóng góp phản ánh hoạt động phát triển, nhưng bị nhiễu bởi repo môn học. Một xếp hạng chung như A8 chỉ thấy được loại thứ nhất.

## A9. Metric cộng đồng: tỷ lệ issue được phản hồi trong 72 giờ (IRR72)

**Động cơ.** Người mới thường đóng góp đầu tiên bằng cách mở issue. Nếu không ai trả lời, họ ít khi quay lại. Retention 3 tháng không đo được với 3 tuần dữ liệu, còn phản hồi 72 giờ thì quan sát được trọn vẹn.

**Công thức** (`jobs/gold/build.py`, bảng `gold.issue_response` → `gold.community_metric`):
- Issue tính vào: do người (không phải `[bot]`) mở, ngày 03–20/03, để có đủ 72 giờ quan sát trước khi dữ liệu kết thúc.
- Phản hồi: comment đầu tiên trên chính issue đó (không tính comment trên PR), hoặc sự kiện đóng issue, bởi một người khác người mở và không phải bot.
- IRR72 của repo = số issue được phản hồi trong 72 giờ / số issue.
- Repo được xét (`eligible`) khi:
  - có ít nhất 10 issue,
  - có ít nhất 5 người mở khác nhau,
  - không ai mở quá 50 % số issue.
- Lý do của điều kiện thứ hai và thứ ba: lần chạy đầu, top repo toàn là luồng issue tự động (upptime, CrashReports, tài khoản test), do một tài khoản không mang `[bot]` mở hàng nghìn issue.

**Quy mô.** Metric tính trên 988.311 issue, ghép với 4,4M comment và các sự kiện đóng issue (join theo `repo_id, issue_number`). Có 17.730 repo đạt ít nhất 10 issue; 5.231 repo đạt điều kiện eligible.

**Phân bố trên 5.231 repo eligible:**

| | p10 | p25 | trung vị | p75 | p90 |
|---|---|---|---|---|---|
| IRR72 | 0,072 | 0,217 | **0,45** | 0,668 | 0,829 |
| Giờ đến phản hồi (trung vị mỗi repo, chỉ issue được phản hồi; 4.902 repo có ít nhất 1 issue được phản hồi) | 0,55 | 1,68 | **4,86** | 12,4 | 22,9 |

- 6,3 % repo eligible không phản hồi issue nào trong 72 giờ.
- Gộp chung 172.333 issue của các repo eligible thì IRR72 là 0,427.
- 12.499 repo bị loại có IRR72 gộp chỉ 0,062, đúng với giả thuyết đó là luồng issue tự động.

**Ví dụ** (`a09b`):

| Repo | IRR72 | Giờ phản hồi (trung vị) | Nhận xét |
|---|---|---|---|
| langgenius/dify | 0,70 (1.045 issue, 740 người mở) | 0,55 | Phản hồi rất nhanh dù lượng issue lớn |
| llvm/llvm-project | 0,76 | 0,13 | |
| home-assistant/core | 0,60 | 2,55 | |
| microsoft/vscode | 0,52 | 4,8 | |
| stackblitz/bolt.new | 0,10 (759 issue) | | Cộng đồng lớn nhưng phần lớn issue không được trả lời |
| Kas-tle/java2bedrock.sh | 0 | | Đã kiểm chứng: issue là form yêu cầu chuyển đổi resource pack (tiêu đề kiểu "[Pack]: Titan"), chỉ `github-actions[bot]` trả lời. IRR72 = 0 đúng theo định nghĩa |
| session-foundation/session-desktop | 0 | | Đã kiểm chứng: issue chuyển từ repo cũ, không phải issue mới, nên IRR72 = 0 là sai (xem hạn chế) |

**Hạn chế:**
- Chỉ thấy repo public.
- Comment qua email hoặc phản hồi bằng label không được tính.
- Bot không có `[bot]` trong login vẫn bị tính là người.
- Issue mở ngày 21–23/03 bị bỏ vì chưa đủ 72 giờ quan sát trước khi dữ liệu kết thúc (nếu giữ, các issue này dễ bị tính nhầm là không được phản hồi).
- Issue chuyển từ repo khác bị tính là issue mới chưa được phản hồi: 4.031 trên 172.333 issue của repo eligible (2,3 %), ở 253 repo; 29 repo có từ một nửa số issue trở lên là loại này (`scripts/check_transferred_issues.sql` → `docs/data/transferred_issues.txt`). Cách sửa: chỉ tính issue có `issue_created_at` gần thời điểm event. Chưa sửa để giữ nguyên số liệu đã đưa vào báo cáo và dashboard.

## Kiểm chứng với nguồn ngoài (đã làm 13/12/2026)

18 repo từ A4, A8, A8b, A8c, A9b được đối chiếu với GitHub API, trang GitHub và Hacker News. Kết quả và lệnh chạy lại: `docs/data/analytics-check.md`.
