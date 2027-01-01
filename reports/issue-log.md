# Issue log — Checkpoint 6 và 7 (Nhóm 3)

Người phụ trách là đề xuất theo vai trò trong README, nhóm xác nhận lại. Hạn "Trước B15" = trước buổi bảo vệ, nhóm điền ngày cụ thể.

| ID | Mức | Mô tả / evidence | Người phụ trách | Hạn | Test xác nhận | Trạng thái |
|---|---|---|---|---|---|---|
| I01 | P1 | Evidence được tạo khi code CP6 chưa commit (`git_dirty = true`) | Hương | Xong | Bản clone sạch của `d094374` cho đúng `code_sha256` của evidence lúc đó. Sau khi sửa I09, evidence chạy lại với `1b2a662152ba…`; đối chiếu bằng README mục 10.4 | FIXED |
| I02 | P1 | Pipeline CP6 mới chạy trên một máy | Dương | Xong | Máy thứ hai (Python 3.12.10, Java 17.0.12) đạt 6/6 PASS: `evidence/checkpoint6/tests/may_thu_hai_20261218T021916Z.txt`. PaySim đầy đủ cũng SUCCESS, kết quả trùng: `may_thu_hai_paysim_day_du.txt` | FIXED |
| I03 | P1 | Tên đăng ký có "theo thời gian thực", hệ thống thực tế là batch. Slide, báo cáo và README của CP7 đã bỏ cụm này | Hương | Trước B15 | Giảng viên đồng ý với tên đã sửa | Chờ giảng viên xác nhận |
| I04 | P2 | Runtime dao động trên cùng máy: 41–50 s lúc benchmark 18/12, 69–105 s ngày 28/12. Khi chậm thì mọi bước cùng chậm, kể cả băm file không dùng Spark, nên là tốc độ chung của máy. Thiếu RAM không giải thích được (`evidence/checkpoint7/tai_nguyen_may.csv`) | Dũng | Trước B15 | Đóng ứng dụng khác, cắm sạc, đặt chế độ nguồn hiệu năng cao, chạy lại 3 lần, ghi runtime | OPEN, đã thu hẹp nguyên nhân |
| I05 | P2 | `latest.json` chỉ an toàn với một tiến trình ghi; bản build cũ (khoảng 255 MB mỗi bản) phải xóa tay | Dương | Sau B15 | Không chặn demo; ghi ở mục giới hạn | ACCEPTED |
| I06 | P2 | Config chốt sẵn SHA-256 và số đối soát, nên mỗi snapshot mới phải cập nhật `config/pipeline.json` bằng tay | Hằng My | Sau B15 | Không chặn demo; ghi ở mục giới hạn | ACCEPTED |
| I07 | P1 | Ingest gặp bản trùng thì bỏ qua nhưng không cập nhật `manifest.json`, nên nạp A, B rồi lại A thì con trỏ vẫn ở B | Dương | Xong | Benchmark chạy với `metadata_dir` trống trên raw đã có: 12/12 lần SUCCESS | FIXED |
| I08 | P1 | `latest.json` được ghi đè trực tiếp, hỏng giữa chừng thì serving không đọc được | Dũng | Xong | `run_pipeline.py` ghi file tạm rồi `os.replace`; T05 xác nhận run lỗi không đổi con trỏ | FIXED |
| I09 | P1 | `manifest.json` trong Git trỏ tới bản raw của máy khác. Máy đã có raw riêng thì ingest bỏ qua bản trùng nhưng không trỏ lại, nên dừng ở `verify_bronze`. Gặp trên máy thứ hai (run `20261218T023059Z_a958cf64`) | Dương | Xong | Ingest kiểm file raw có thật trước khi giữ con trỏ; ca `T06_foreign_manifest` PASS trên cả hai máy | FIXED |
| I10 | P2 | Lợi ích của `persist_classified` ở mức cả pipeline không lặp lại được: CP6 1,03× (5/5 vòng), đo lại CP7 1,02× (1/3 vòng, khoảng đo chồng nhau). Kết quả hai bên giống hệt | Dũng | Sau B15 | Đo lại ít nhất 5 vòng khi máy ổn định | ACCEPTED: không tuyên bố nhanh hơn |

P0: không có.
