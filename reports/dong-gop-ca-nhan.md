# Đóng góp cá nhân — Nhóm 3

Phần phụ trách lấy theo phân công trong README. Minh chứng lấy từ lịch sử Git và cột `owner` trong [bảng kiểm thử](test-results-checkpoint7.csv).
Mở một commit bằng `git show <mã>`.

| Thành viên | Tài khoản Git | Phần phụ trách | Minh chứng |
|---|---|---|---|
| Hoàng Thị Diệu Hương (nhóm trưởng) | `huonghoang211105` | Pipeline Spark CP3, công cụ đo và tối ưu CP4, tổng hợp tài liệu | Commit `1aa5272`, `eee6567`, `ae84592`, `d2b15a5`, `a3ac9d9`; phụ trách T01 |
| Nguyễn Thị Hằng My | Chưa có commit đứng tên | Schema, các phép biến đổi T1–T4, quy tắc chất lượng | Phụ trách T02. Minh chứng riêng: thành viên bổ sung |
| Nguyễn Hoàng Dương | `hduowg28` | Môi trường, nạp dữ liệu, kiểm manifest, chạy lại | Commit `694f102`, `eccd48e`, `f3cbc2b`, `a4e66cd`; phụ trách T04, T05, T04-full |
| Thân Văn Dũng | `DUNGTRAILE` | Lưu trữ và truy vấn CP5, pipeline một lệnh và kiểm thử CP6 | Commit `4a4e7f2`, `28bb00e`, `aa67755`; phụ trách T03, T06, T03-full |

## Phần mỗi người cần giải thích được

| Thành viên | Đoạn code hoặc test để mở | Vấn đề đã gặp trong phần này | Nếu làm lại |
|---|---|---|---|
| Hương | `duplicate_profile` trong `src/quality_report.py` | Đếm trùng theo 11 cột làm shuffle 413,8 MiB và tràn đĩa. Đổi sang băm 64 bit, shuffle còn 67,6 MiB | Lưu Parquet sớm hơn, vì đọc lại CSV nhiều lần là chi phí lớn còn lại |
| Hằng My | `split_silver` trong `src/storage_common.py`; test T02 | PaySim không có mã giao dịch và không có dòng lỗi. Dùng khóa ba cột, và chứng minh quy tắc bằng 9 dòng lỗi tự tạo | Đưa các quy tắc ra file cấu hình |
| Dương | `src/ingest_paysim.py`; ca `T06_foreign_manifest` | Manifest trong Git trỏ tới dữ liệu của máy khác, máy thứ hai dừng ở `verify_bronze` (I09) | Không đưa con trỏ theo từng máy vào Git |
| Dũng | `publish` trong `src/run_pipeline.py`; test T05 | Ghi đè trực tiếp `latest.json` có thể để lại file hỏng. Ghi file tạm rồi `os.replace` (I08) | Ghi thêm RAM và ổ đĩa vào log ngay từ đầu |

Cột "Nếu làm lại" là gợi ý để chuẩn bị. Mỗi người sửa theo ý mình trước khi bảo vệ.
