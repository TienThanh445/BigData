# Kiểm chứng kết quả phân tích với nguồn ngoài (13/12/2026)

Mục tiêu: xem các repo nổi bật trong A4, A8, A8b, A9b có khớp với thực tế không, hay là lỗi của dữ liệu hoặc của cách tính.

Nguồn đối chiếu:
- GitHub API công khai, không cần đăng nhập (`scripts/github_check.py`, kết quả `docs/data/github_check.txt`);
- Hacker News qua API tìm kiếm Algolia: bài đăng có link tới repo, trong khoảng từ 2 ngày trước đến 1 ngày sau ngày đỉnh;
- trang web GitHub của issue (mở trực tiếp: session-desktop #546, trang Issues của Flowseal/zapret-discord-youtube lọc theo ngày tạo, bolt.new);
- chính dữ liệu GH Archive của nhóm (`scripts/check_transferred_issues.sql` → `docs/data/transferred_issues.txt`; `scripts/check_deleted_repos.sql` → `docs/data/deleted_repos_activity.txt`).

Lệnh chạy lại (Ubuntu WSL, gốc repo; script GitHub chạy tối đa 2 lần mỗi giờ vì giới hạn 60 request/giờ khi không đăng nhập):

```bash
python3 scripts/github_check.py > docs/data/github_check.txt
trino < scripts/check_transferred_issues.sql > docs/data/transferred_issues.txt
trino < scripts/check_deleted_repos.sql > docs/data/deleted_repos_activity.txt
```

Lưu ý: số liệu GitHub là của ngày chạy (12/2026), không phải 3/2025. Repo đã xoá, issue đã gỡ hay lượt bỏ sao không còn trên GitHub nhưng vẫn còn trong GH Archive. Định kiểm tra trực tiếp người gắn sao theo ngày, nhưng API danh sách stargazer có thời gian giờ đòi đăng nhập, nên dùng Hacker News thay thế.

## Kết quả

| Repo | Phân tích | GH Archive thấy | Đối chiếu | Kết luận |
|---|---|---|---|---|
| microsoft/typescript-go | A8b, A4 | Ngày lớn đầu tiên 11/03, 4.569 actor | Repo tạo 19/09/2024 nhưng lần đầu xuất hiện trong GH Archive ngày 11/03, tức để private đến hôm đó. HN 11/03 17:21 UTC, bài "Why Go?" 130 điểm | **Khớp:** ngày công bố |
| openai/openai-agents-python | A8b | Ngày lớn đầu tiên 11/03, 748 actor | Repo tạo đúng 11/03/2025. HN 11/03 "OpenAI Agents SDK" | **Khớp** |
| ai-dynamo/dynamo | A8b | Ngày lớn đầu tiên 18/03, 304 actor | Repo tạo 03/03 (private), HN 18/03 20:44 UTC "Nvidia Dynamo: A Datacenter Scale Distributed Inference Serving Framework", 150 điểm | **Khớp:** công bố ngày 18/03 |
| suitenumerique/docs | A8 (z = 541) | 2.176 sao ngày 16/03 | HN 16/03 11:38 UTC "Docs – Open source alternative to Notion or Outline", **1.952 điểm** | **Khớp:** lên trang nhất HN |
| kern/filepizza | A8 (z = 299) | 558 sao ngày 12/03 | HN 12/03 12:08 UTC "Peer-to-peer file transfers in the browser", 606 điểm | **Khớp** |
| ZachGoldberg/Startup-CTO-Handbook | A8 (z = 117) | 1.197 sao ngày 12/03 | HN 11/03 22:18 UTC "The Startup CTO's Handbook", 649 điểm (đỉnh sao rơi vào ngày UTC hôm sau) | **Khớp** |
| Devolutions/IronRDP | A8 (z = 145) | 326 sao ngày 21/03 | HN 21/03 15:35 UTC "IronRDP: a Rust implementation of Microsoft's RDP protocol", 545 điểm | **Khớp** |
| ocrmypdf/OCRmyPDF, camel-ai/owl, browser-use/browser-use | A8, A4 | Đỉnh sao 21/03, 07/03, 11/03 | Repo còn; số sao hiện nay (35.562; 20.202; 123.369) lớn hơn số sao GH Archive ghi được trong 3 tuần. Không có bài HN dẫn thẳng link repo trong khoảng ngày đỉnh | Không bác bỏ; nguồn của đợt tăng nằm ngoài HN |
| vj013il/abyss-trader-pro | A8 | 200 sao trong một ngày (20/03), 0 fork; cả kỳ chỉ 1 tài khoản push (21 lần) | Repo **đã bị xoá** (404) | **Nghi sao ảo:** hàng trăm sao cho repo chỉ một người làm, repo sau đó biến mất |
| othmerinqw/Solana_Trading_Mev-Bot | A8b | 231 actor, 1.697 event ngày 18/03; cả kỳ 203 sao, 170 fork từ các tài khoản khác nhau, 2.346 push của 1 tài khoản | Repo **đã bị xoá** (404) | Cùng kiểu trên (repo "bot giao dịch" bị xoá) |
| langmanus/langmanus | A8b | 712 actor ngày 18/03 | 404 (đã xoá hoặc đổi tên), không có bài HN | Không kiểm chứng được |
| session-foundation/session-desktop, oxen-io/session-desktop-temp | A8, A8c, A9b | 983 và 1.010 issue "mở" ngày 20/03, IRR72 = 0 | Xem mục dưới | **Sai cách hiểu:** không phải đợt mở issue hàng loạt mà là **chuyển issue** giữa repo |
| Flowseal/zapret-discord-youtube | A8c (người đóng góp) | 319 người bình luận issue (930 bình luận) ngày 20/03 | Trang Issues, lọc `created:2025-03-19..2025-03-20`: 64 issue; issue "RIP (rest in peace) zapret?" có 693 bình luận, nhiều issue khác là người dùng ở các vùng khác nhau báo công cụ ngừng hoạt động | **Khớp:** đợt người dùng vào báo lỗi cùng lúc, không phải hoạt động phát triển |
| Kas-tle/java2bedrock.sh | A9b | 1.302 issue (03–20/03), 389 người mở, IRR72 = 0 | Còn 1.413 issue tạo trong khoảng này, 1.410 issue có comment. Tiêu đề kiểu "[Pack]: Titan"; người comment là `github-actions[bot]` | **Khớp định nghĩa:** issue là form gửi yêu cầu chuyển đổi resource pack, chỉ bot trả lời. IRR72 = 0 đúng vì không tính bot |
| stackblitz/bolt.new | A9b | 759 issue, IRR72 = 0,096 | Repo hiện đã tắt tab Issues, issue cũ trả 404 | Không kiểm chứng được |

## Phát hiện: issue chuyển repo bị tính là issue mới

Session (ứng dụng nhắn tin) dời mã nguồn từ `oxen-io` sang `session-foundation` ngày 20/03/2025 và chuyển cả issue sang theo hai bước:

| Repo | Số event `opened` | Người mở khác nhau | Issue gốc tạo trong khoảng | Event từ … đến (UTC) |
|---|---|---|---|---|
| oxen-io/session-desktop-temp | 1.010 | 362 | 11/12/2018 → 11/03/2025 | 06:43 → 08:39 |
| session-foundation/session-desktop | 983 | 353 | 11/12/2018 → 11/03/2025 | 08:46 → 09:27 |

- GH Archive ghi một issue được chuyển sang thành `IssuesEvent` với `action = opened`, nhưng `issue.created_at` vẫn là ngày tạo gốc. Ví dụ issue #546 trên GitHub ghi "KeeJef transferred this issue from oxen-io/session-desktop", rồi tiếp "stfsession transferred this issue".
- Vì vậy GitHub search `created:2025-03-20` trả về 0 issue cho session-desktop: các issue này không được tạo ngày 20/03.
- **Ảnh hưởng đến A8, A8c:** đỉnh z = 138 (A8) và z = 140 (A8c, người đóng góp) của session-desktop là do chuyển repo, không phải hoạt động thật của cộng đồng. "Actor" ở đây là tác giả gốc của issue.
- **Ảnh hưởng đến A9 (IRR72):** issue chuyển sang không có comment mới nên bị tính là "không được phản hồi". Đo trên toàn bộ dữ liệu (`docs/data/transferred_issues.txt`):
  - 8.081 trong 988.312 event `opened` (0,8 %) có issue tạo sớm hơn event quá 1 ngày, nằm ở 1.204 repo;
  - trong 5.231 repo eligible: 253 repo có loại issue này, tổng 4.031 trên 172.333 issue (2,3 %); 29 repo có từ một nửa số issue trở lên là loại này, IRR72 của các repo này không đáng tin.
  - Phân bố chung của IRR72 (trung vị 0,45, gộp 0,427) thay đổi ít, vì 2,3 % issue là nhỏ.
- **Cách sửa** (chưa làm, vì sẽ đổi số liệu A8/A9 đã đưa vào báo cáo và dashboard): trong `jobs/gold/build.py`, chỉ tính issue mới khi `issue_created_at` không sớm hơn thời điểm event quá 1 ngày; A8/A8c cũng loại các event này khỏi số người đóng góp.

## Tóm tắt

- 7 repo có đỉnh tăng sao hoặc mới nổi khớp với một sự kiện công khai đúng ngày: bài lên Hacker News, hoặc ngày công bố (typescript-go, openai-agents-python, Dynamo).
- 2 repo "bot giao dịch" nhận sao từ hàng trăm tài khoản nhưng chỉ một người push, nay đã bị GitHub xoá. Đây là dấu hiệu sao ảo; A8 hiện không phân biệt được loại này.
- Đợt bình luận của Flowseal/zapret-discord-youtube (A8c) đúng là người dùng cùng vào báo lỗi.
- IRR72 = 0 của java2bedrock.sh đúng: chỉ bot trả lời.
- Đợt "983 issue mở" của session-desktop là chuyển issue khi dời repo, không phải đợt mở issue hàng loạt như đã diễn giải trước đây. Lỗi này ảnh hưởng nhỏ đến phân bố IRR72 nhưng đẩy một repo lên đầu A8/A8c.
- Không kiểm chứng được: bolt.new (đã tắt Issues), langmanus (repo không còn).
