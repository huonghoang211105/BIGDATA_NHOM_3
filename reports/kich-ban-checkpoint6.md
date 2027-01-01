# Kịch bản thuyết trình Checkpoint 6 — Nhóm 3

Người trình bày: Dũng. Thời gian ước lượng: 7–8 phút, chưa tính hỏi đáp. Slide: `BigData_DoAn6_Checkpoint6_Report_Nhom3.pptx`.

**Chuẩn bị trước giờ báo cáo:** mở PowerShell tại thư mục repo, bật môi trường và chạy thử cả hai lệnh một lần. Lệnh đầu dùng ở slide 2, lệnh sau chỉ dùng khi thầy cô muốn xem cả quy trình chạy.

```powershell
.\.venv\Scripts\Activate.ps1
python src/serve.py --day 17
python src/run_pipeline.py --config config/pipeline.fixture.json
```

## Slide 1: Kiến trúc (khoảng 1 phút 15)

> Em chào thầy cô và các bạn. Em là Dũng, đại diện nhóm 3 gồm Hương, Hằng My, Dương và em, xin trình bày Checkpoint 6 với đề tài phát hiện gian lận tài chính trên bộ dữ liệu PaySim.
>
> Ở checkpoint này, nhóm em ghép các phần đã làm thành một hệ thống hoàn chỉnh, rồi kiểm thử và đo hiệu năng.

*(Chỉ sơ đồ từ trái sang phải.)*

> Hệ thống có năm bước. Nguồn là file CSV của PaySim, dung lượng 493,5 MB. Ở bước Ingest, nhóm em kiểm mã SHA-256 và cấu trúc 11 cột để chắc chắn file không bị thay đổi, rồi lưu bản gốc vào tầng Bronze.
>
> Tiếp theo, Spark đọc dữ liệu và áp dụng 7 quy tắc chất lượng. Dòng vi phạm được tách riêng kèm lý do. Nếu sai kiểu dữ liệu thì hệ thống dừng luôn.
>
> Dữ liệu sạch được lưu ở Silver, chia theo ngày. Gold là bảng tổng hợp theo ngày và loại giao dịch. Cuối cùng, chuyên viên rủi ro truy vấn bằng Spark SQL.
>
> Điểm quan trọng là bước kiểm soát trước khi công bố. Đủ 19 kiểm tra đạt thì file latest.json mới trỏ sang bản mới. Nếu có lỗi, người dùng vẫn thấy bản đúng trước đó.
>
> Nhóm em chọn xử lý theo lô vì dữ liệu là file tĩnh và câu hỏi là thống kê theo ngày. Đổi lại, hệ thống chưa cảnh báo được ngay khi giao dịch phát sinh.

## Slide 2: Demo (khoảng 1 phút 15)

*(Chỉ cột bên trái.)*

> Toàn bộ quy trình, từ đọc file nguồn đến công bố kết quả, chạy bằng một lệnh là run_pipeline.py. Mỗi lần chạy có một mã riêng để tra lại log và kết quả.
>
> Trên slide là lần chạy với PaySim đầy đủ: hơn 6,36 triệu giao dịch, không có dòng nào bị loại, tổng hợp thành 152 dòng Gold. Trong đó có 8.213 giao dịch gian lận, tổng giá trị khoảng 12,06 tỷ theo đơn vị tiền của PaySim.
>
> Từ kết quả này, nhóm em đặt câu hỏi: trong ngày 17, loại giao dịch nào gây thiệt hại gian lận lớn nhất? Em xin chạy truy vấn trực tiếp.

*(Chạy lệnh, rồi chỉ bảng bên phải slide trong lúc chờ.)*

```powershell
python src/serve.py --day 17
```

> Câu trả lời là chuyển tiền, gần 321 triệu. Rút tiền gần bằng, khoảng 316 triệu. Mỗi loại có 160 vụ. Ba loại còn lại không có gian lận. Vì vậy, chuyên viên rủi ro nên ưu tiên kiểm tra hai loại này.

*(Khi lệnh chạy xong.)*

> Kết quả trên màn hình khớp với bảng trên slide.

## Slide 3: Kiểm thử (khoảng 1 phút 30)

> Nhóm em có 8 bài kiểm thử và cả 8 đều đạt. Sáu bài đầu dùng một bộ dữ liệu mẫu 17 dòng do nhóm em tự viết, gồm 8 dòng đúng và 9 dòng lỗi. Vì dữ liệu nhỏ nên nhóm em tính tay được kết quả mong đợi.
>
> T01 chạy bình thường, kết quả khớp với bản tính tay. T02 kiểm tra chất lượng: cả 9 dòng lỗi bị loại đúng lý do. T03 đối soát: 17 dòng vào bằng 8 dòng nhận cộng 9 dòng loại, tổng tiền ở Silver và Gold bằng nhau. T04 chạy lại lần hai, dữ liệu không bị nhân đôi.
>
> Em xin nhấn mạnh T05. Nhóm em cố ý gây bốn lỗi: thiếu file, hỏng cấu hình, dữ liệu bị sửa và lệch tổng tiền. Lỗi cuối xảy ra sau khi Gold đã ghi xong. Cả bốn lần, hệ thống đều dừng, báo rõ lý do, và dữ liệu đang phục vụ không thay đổi.
>
> T06 khôi phục lại đầu vào rồi chạy lại, kết quả giống hệt T01.
>
> Hai bài cuối chạy trên toàn bộ PaySim. Nhóm em tính lại 152 nhóm từ file CSV bằng Python thuần, không dùng Spark, và tất cả đều khớp. Chạy lại lần hai cũng cho kết quả giống hệt.

## Slide 4: Benchmark (khoảng 1 phút 15)

> Về hiệu năng, nhóm em chỉ thay đổi một điểm. Bản cũ phân loại dữ liệu CSV hai lần, một lần để ghi Silver và một lần để ghi dòng lỗi. Bản mới giữ lại kết quả phân loại nên chỉ làm một lần.
>
> Nhóm em đo toàn bộ quy trình trên cùng một máy. Mỗi bên chạy khởi động một lần rồi bỏ kết quả đó, sau đó đo năm lần xen kẽ để hai bên chịu điều kiện máy như nhau.
>
> Trung vị giảm từ 46,7 xuống 45,4 giây, tức nhanh hơn 1,03 lần. Bản mới nhanh hơn ở cả năm vòng, nhưng mức cải thiện nhỏ và khoảng đo của hai bên còn chồng nhau. Nhóm em vẫn giữ thay đổi này vì kết quả giống hệt và code thêm rất ít.
>
> Về giám sát, mỗi lần chạy đều ghi log thời gian từng bước, số dòng và lỗi nếu có. Nhờ đó, nhóm em thấy có một lần chạy mất 94,7 giây. Hiện chưa rõ nguyên nhân và nhóm em đang theo dõi.

## Slide 5: Nghiệm thu (khoảng 1 phút 30)

*(Chỉ lần lượt từng hàng trên slide.)*

> Từ kết quả kiểm thử và đo hiệu năng, nhóm em tự nghiệm thu và đánh giá trạng thái là CONDITIONAL, tức là đạt có điều kiện. Hệ thống đã chạy thông từ đầu đến cuối trên hơn 6,36 triệu dòng, 8 trên 8 bài test đều đạt, và không có lỗi mức P0, tức là lỗi chặn demo hoặc làm sai kết quả.
>
> Nhóm em chưa ghi READY vì còn một việc mức P1. Tên đề tài có chữ "thời gian thực", trong khi hệ thống đang xử lý theo lô và chưa có Kafka. Nhóm em muốn nói rõ điều này và mong thầy cô góp ý cách gọi cho phù hợp.
>
> Ngoài ra còn một việc mức P2: thời gian chạy dao động từ 41 đến 95 giây trên cùng một máy. Việc này không làm sai kết quả, nhưng nhóm em chưa tìm ra nguyên nhân.
>
> Về bàn giao, mã nguồn và hướng dẫn chạy đã có trên GitHub, ở README mục 10. Để kiểm tra người khác có chạy lại được không, nhóm em đã chạy trên máy thứ hai. Sáu bài test mẫu đều đạt, và PaySim đầy đủ cho kết quả trùng với máy đầu.
>
> Lần chạy đó cũng giúp nhóm em phát hiện một lỗi: file manifest trên GitHub trỏ tới đường dẫn dữ liệu của máy đầu, nên máy thứ hai không tìm thấy file. Nhóm em đã sửa, thêm trường hợp này vào bài test T06 và chạy lại đạt trên cả hai máy.
>
> Với buổi demo cuối kỳ, nhóm em sẽ chạy dữ liệu mẫu, truy vấn ngày 17 và xem lịch sử các lần chạy. Nếu máy gặp sự cố, nhóm em dùng log đã ghi sẵn và sẽ nói rõ đó không phải kết quả chạy trực tiếp.
>
> Sau đây là phân công cụ thể cho các việc còn lại.

## Slide 6: Kế hoạch (khoảng 40 giây)

> Trước buổi 15, nhóm em dự kiến phân công như sau. Hương thống nhất tên đề tài với thầy cô. Dương chạy thử trọn kịch bản demo trên máy dự phòng. Em tìm nguyên nhân thời gian chạy dao động và chạy lại toàn bộ test. Hằng My rà lại các quy tắc chất lượng và chuẩn bị phần hỏi đáp.
>
> Khi cả 8 bài test đạt trên bản cuối, một thành viên khác người viết code sẽ kiểm tra chéo, rồi nhóm em chốt bản nộp.
>
> Phần trình bày của nhóm em đến đây là hết. Em cảm ơn thầy cô và các bạn đã lắng nghe, nhóm em rất mong nhận được góp ý ạ.

---

## Nếu chỉ có 4 phút

Cắt theo thứ tự:

1. Đoạn giám sát và 94,7 giây ở slide 4.
2. T01 đến T04 ở slide 3: chỉ nói "các bài này đều khớp kết quả mong đợi", rồi vào thẳng T05.
3. Slide 5: chỉ nói trạng thái CONDITIONAL, lý do "thời gian thực" và kết quả trên máy thứ hai.
4. Phần mô tả từng bước ở slide 1: chỉ đọc tên năm bước.

## Nếu thầy cô muốn xem cả quy trình chạy

Chạy với 17 dòng mẫu, mất khoảng 20–30 giây. PaySim đầy đủ mất khoảng một phút trở lên.

```powershell
python src/run_pipeline.py --config config/pipeline.fixture.json
```

Nói: "Em chạy trên 17 dòng mẫu cho nhanh. Dữ liệu mẫu được lưu riêng, không ảnh hưởng kết quả PaySim vừa truy vấn."

## Nếu demo bị lỗi

Nói: "Phần chạy trực tiếp đang gặp trục trặc, em xin dùng log đã ghi sẵn của nhóm." Mở log trong `evidence/checkpoint6/tests/`. Không giới thiệu log ghi sẵn như kết quả chạy trực tiếp.

## Câu hỏi có thể gặp

**1. Đề tài ghi thời gian thực, sao lại xử lý theo lô?**
Dữ liệu PaySim là file tĩnh và câu hỏi là thống kê theo ngày nên nhóm em làm theo lô trước. Phần thời gian thực chưa triển khai, nhóm em đã ghi vào issue log mã I03 và xin ý kiến thầy cô.

**2. Hệ thống có tự phát hiện gian lận không?**
Chưa ạ. Hệ thống thống kê theo nhãn `isFraud` có sẵn trong PaySim, chưa dự đoán cho giao dịch mới.

**3. Vì sao hơn 6 triệu dòng mà không loại dòng nào?**
Vì dữ liệu PaySim đáp ứng đủ các quy tắc. Để chứng minh quy tắc có hoạt động, nhóm em tạo 9 dòng lỗi trong dữ liệu mẫu, và cả 9 bị loại đúng lý do ở T02.

**4. Từ hơn 6 triệu dòng còn 152 dòng, có mất dữ liệu không?**
Không ạ. 152 dòng là bảng tổng hợp theo ngày và loại giao dịch. Dữ liệu chi tiết vẫn còn ở Silver, và tổng số giao dịch, tổng tiền của hai tầng bằng nhau.

**5. Vì sao chỉ nhanh hơn 1,03 lần?**
Vì nhóm em chỉ bỏ một lượt phân loại CSV. Khởi động Spark, ghi dữ liệu và các bước kiểm tra vẫn phải chạy. Nhóm em chưa đo riêng từng phần nên chưa nói được mỗi phần chiếm bao nhiêu.

**6. Vì sao Checkpoint 5 nhanh hơn 5,47 lần mà lần này chỉ 1,03?**
Hai lần đo khác phạm vi. Checkpoint 5 đo một truy vấn khi chuyển từ CSV sang Parquet. Lần này đo cả quy trình. Vì vậy không so trực tiếp và không cộng dồn được.

**7. Vì sao dùng trung vị?**
Trung vị ít bị ảnh hưởng bởi một lần chạy chậm bất thường. Speedup bằng trung vị bản cũ chia trung vị bản mới: 46,715 / 45,363 = 1,03.

**8. Vì sao có lần chạy 41 giây, có lần 95 giây?**
Nhóm em chưa xác định được nguyên nhân. Nhóm em sẽ xem thời gian từng bước trong log và kiểm tra tải CPU, RAM, ổ đĩa khi chạy lại.

**9. Đang chạy mà lỗi thì sao?**
Hệ thống dừng, trả mã lỗi 1 và ghi FAILED vào log. File `latest.json` không đổi nên người dùng vẫn truy vấn được bản đúng trước đó. T05 đã kiểm chứng điều này.

**10. Làm sao biết Spark tính đúng?**
Dữ liệu mẫu được tính tay. Với PaySim đầy đủ, nhóm em tính lại 152 nhóm, mỗi nhóm 4 chỉ số, bằng Python thuần từ file CSV, và tất cả đều khớp.

**11. Dữ liệu chưa tới 500 MB, sao phải dùng Spark?**
Với dung lượng này, công cụ đơn giản hơn vẫn xử lý được. Nhóm em dùng Spark để thực hành cách xử lý dữ liệu lớn. Hệ thống mới chạy trên một máy, chưa thử trên cụm nhiều máy.

## Số liệu cần nhớ

| Nội dung | Số liệu |
|---|---:|
| Dung lượng, số cột | 493,5 MB, 11 cột |
| Tổng giao dịch | 6.362.620 |
| Giao dịch gian lận | 8.213 |
| Tổng tiền gian lận | 12,06 tỷ |
| Ngày 17: chuyển tiền / rút tiền | 320,9 triệu / 316,0 triệu |
| Quy tắc chất lượng / kiểm tra trước công bố | 7 / 19 |
| Số dòng Gold | 152 |
| Dữ liệu mẫu | 17 dòng: 8 nhận, 9 loại |
| Kiểm thử | 8/8 đạt |
| Trung vị bản cũ / bản mới | 46,715 s / 45,363 s |
| Speedup cả quy trình / riêng bước build | 1,03× / 1,07× |
| Lần chạy chậm nhất | 94,7 s |
| Việc còn mở | I03 (tên đề tài), I04 (thời gian dao động) |
