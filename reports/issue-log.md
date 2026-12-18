# Issue log — Checkpoint 6 (Nhóm 3)

Người phụ trách là đề xuất theo vai trò trong README, nhóm xác nhận lại. Hạn "Trước B15" = trước buổi bảo vệ, nhóm điền ngày cụ thể.

| ID | Mức | Mô tả / evidence | Người phụ trách | Hạn | Test xác nhận | Trạng thái |
|---|---|---|---|---|---|---|
| I01 | P1 | Evidence được tạo khi code CP6 chưa commit (`git_dirty = true`). Mỗi run có ghi `code_sha256` để đối chiếu | Hương | Ngay khi nộp | Commit xong, chạy lệnh ở mục 10.4 README: phải ra đúng `code_sha256` trong `evidence/checkpoint6/runs/*/run.json` | OPEN |
| I02 | P1 | Pipeline CP6 mới chạy trên một máy. Fixture đã chạy được từ bản sao sạch của repo, nhưng vẫn trên máy đó | Dương | Trước B15 | Thành viên khác clone repo, chạy `python tests/test_e2e.py` → 6/6 PASS | OPEN |
| I03 | P1 | Tên đề tài có "theo thời gian thực", hệ thống thực tế là batch. Cần thống nhất cách gọi với giảng viên trước khi bảo vệ | Hương | Trước B15 | Tên đề tài và slide bảo vệ khớp với kiến trúc đã làm | OPEN |
| I04 | P2 | Runtime dao động trên cùng máy: 41–50 s lúc benchmark, sau đó 64,9 s và 94,7 s (`logs/pipeline_runs.jsonl`). Chưa rõ nguyên nhân | Dũng | Trước B15 | Đóng ứng dụng khác, chạy lại 3 lần, ghi runtime | OPEN |
| I05 | P2 | `latest.json` chỉ an toàn với một tiến trình ghi; bản build cũ (khoảng 255 MB mỗi bản) phải xóa tay | Dương | Sau B15 | Không chặn demo; ghi ở mục giới hạn | ACCEPTED |
| I06 | P2 | Config chốt sẵn SHA-256 và số đối soát, nên mỗi snapshot mới phải cập nhật `config/pipeline.json` bằng tay | Hằng My | Sau B15 | Không chặn demo; ghi ở mục giới hạn | ACCEPTED |
| I07 | P1 | Ingest gặp bản trùng thì bỏ qua nhưng không cập nhật `manifest.json`, nên nạp A, B rồi lại A thì con trỏ vẫn ở B | Dương | Xong | Benchmark chạy với `metadata_dir` trống trên raw đã có: 12/12 lần SUCCESS | FIXED |
| I08 | P1 | `latest.json` được ghi đè trực tiếp, hỏng giữa chừng thì serving không đọc được | Dũng | Xong | `run_pipeline.py` ghi file tạm rồi `os.replace`; T05 xác nhận run lỗi không đổi con trỏ | FIXED |

P0: không có.
