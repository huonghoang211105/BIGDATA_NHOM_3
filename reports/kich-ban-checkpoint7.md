# Kịch bản bảo vệ cuối kỳ — Nhóm 3

Mỗi nhóm có 14 phút: 5 phút trình bày, 3 phút demo, 5 phút hỏi đáp, 1 phút chuyển nhóm.
Slide: `BigData_DoAn7_Final_Report_Nhom3.pptx`. Người nói dưới đây là đề xuất theo phần phụ trách, nhóm đổi được.

## Chuẩn bị trước giờ

1. Cắm sạc, đóng trình duyệt và ứng dụng nặng.
2. Mở PowerShell tại thư mục repo, bật môi trường, chạy thử cả ba lệnh một lần:

```powershell
.\.venv\Scripts\Activate.ps1
python src/run_pipeline.py --config config/pipeline.fixture.json
python src/serve.py --day 17
python src/run_pipeline.py --status
```

3. Mở sẵn: slide, `data/fixtures/transactions.csv`, `reports/test-results-checkpoint7.csv`.

---

## Phần 1. Trình bày (5 phút)

### Slide 1 — Đề tài (20 giây, Hương)

> Em chào thầy cô và các bạn. Nhóm 3 gồm Hương, Hằng My, Dương và Dũng, trình bày đề tài phát hiện gian lận tài chính trên dữ liệu PaySim. Hệ thống xử lý theo lô, giúp chuyên viên rủi ro biết mỗi ngày nên kiểm tra loại giao dịch nào trước.

### Slide 2 — Bài toán (30 giây, Hương)

> Hơn 6,36 triệu giao dịch chỉ có 8.213 vụ gian lận, khoảng 0,13%, nên không thể kiểm tra đều tay. Hệ thống cần tính đúng thiệt hại theo ngày và theo loại giao dịch. Yêu cầu quan trọng nhất là số phải khớp dữ liệu gốc. Nếu có lỗi, người dùng vẫn phải thấy bản đúng trước đó.

### Slide 3 — Dữ liệu (30 giây, Hằng My)

> PaySim là dữ liệu mô phỏng, lấy từ Kaggle, dung lượng 493,5 MB, gồm 11 cột và 31 ngày. Nhóm em cố định một bản bằng mã SHA-256 để ai chạy lại cũng dùng đúng dữ liệu đó. Dữ liệu không có dòng nào vi phạm quy tắc. Vì vậy nhóm em tự tạo 9 dòng lỗi để chứng minh các quy tắc có hoạt động.

### Slide 4 — Kiến trúc (45 giây, Dương)

*(Chỉ sơ đồ từ trái sang phải.)*

> File gốc được kiểm mã băm rồi lưu ở Bronze. Spark áp dụng 7 quy tắc chất lượng, dòng sạch vào Silver, dòng lỗi tách riêng kèm lý do. Gold là bảng chỉ số theo ngày và loại. Người dùng truy vấn bằng Spark SQL.
>
> Trước khi công bố có 19 kiểm tra. Đạt hết thì kết quả mới được đưa ra phục vụ. Sai một kiểm tra thì hệ thống dừng và giữ bản cũ. Nhóm em chọn xử lý theo lô vì câu hỏi là thống kê theo ngày. Đổi lại, hệ thống không báo được gian lận ngay lúc nó xảy ra.

### Slide 5 — Xử lý (40 giây, Hằng My)

> PaySim không có mã giao dịch, nên nhóm em dùng khóa gồm ba cột: thời điểm, tài khoản gửi và tài khoản nhận. Quyết định quan trọng nhất là tổng hợp trước rồi mới nối bảng tên loại. Làm vậy thì phép nối không thể nhân đôi giao dịch và làm sai tổng tiền. Kết quả là hơn 6,36 triệu dòng thành 152 dòng Gold.

### Slide 6 — Lưu trữ và truy vấn (30 giây, Dũng)

> Silver lưu bằng Parquet và chia theo ngày, đúng với cách người dùng lọc. Dung lượng còn khoảng một nửa so với CSV. Ví dụ ngày 17, chuyển tiền gây thiệt hại lớn nhất, gần 321 triệu, rút tiền gần bằng, 316 triệu. Lát nữa em sẽ chạy truy vấn này trực tiếp.

### Slide 7 — Hiệu năng (45 giây, Hương)

> Nhóm em có ba phép đo ở ba phạm vi khác nhau, nên không cộng dồn. Đổi cách đếm dòng trùng nhanh hơn 1,14 lần. Chuyển từ CSV sang Parquet giúp truy vấn một ngày nhanh hơn 5,47 lần, vì chỉ đọc 2,7 MiB, bản CSV phải đọc 528.
>
> Riêng cả pipeline thì chưa có cải thiện rõ. Lần đầu đo được nhanh hơn 1,03 lần. Khi đo lại trên bản chốt, bản mới chỉ nhanh hơn ở một trong ba vòng. Mức chênh này nhỏ hơn dao động của máy, nên nhóm em không kết luận là nhanh hơn.

### Slide 8 — Kiểm thử (45 giây, Dũng)

> Trên bản chốt, cả 8 bài kiểm thử đều đạt. Em xin nói kỹ T05. Nhóm em cố ý gây bốn lỗi, trong đó có một lỗi chỉ lộ ra khi Gold đã ghi xong. Cả bốn lần hệ thống đều dừng, và dữ liệu đang phục vụ không đổi một byte nào.
>
> Với PaySim đầy đủ, nhóm em tính lại 152 nhóm từ file gốc bằng Python thuần, không dùng Spark, và khớp hết.

### Slide 9 — Kết quả (40 giây, Dương)

> Toàn bộ gian lận nằm ở chuyển tiền và rút tiền. Hai loại này chiếm 43,5% số giao dịch, nên chuyên viên bỏ qua được hơn một nửa. Tuy nhiên đây là dữ liệu mô phỏng: ngày 31 cả 272 giao dịch đều là gian lận, điều khó có ngoài thực tế. Muốn áp dụng thật thì phải kiểm lại trên dữ liệu thật.

### Slide 10 — Đóng góp (15 giây, Hương)

> Đây là phần việc của từng người, mỗi bạn sẵn sàng mở minh chứng của mình. Sau đây Dũng xin demo.

---

## Phần 2. Demo (3 phút, Dũng)

**Bước 1. Đầu vào (20 giây).** Mở `data/fixtures/transactions.csv`.

> Đây là 17 giao dịch mẫu nhóm em tự viết: 8 dòng đúng, 9 dòng lỗi. Phần này chạy trực tiếp.

**Bước 2. Chạy pipeline (60–70 giây).**

```powershell
python src/run_pipeline.py --config config/pipeline.fixture.json
```

> Mỗi dòng PASS là một kiểm tra trước khi công bố. 17 dòng vào, 8 dòng nhận, 9 dòng loại, tổng tiền 2.851,10, đúng bằng số tính tay.

**Bước 3. Truy vấn PaySim (40 giây).**

```powershell
python src/serve.py --day 17
```

> Truy vấn này chạy trực tiếp, trên bảng Gold của PaySim mà nhóm em đã build từ trước. Kết quả khớp với slide 6.

**Bước 4. Lịch sử và test (30 giây).**

```powershell
python src/run_pipeline.py --status
```

> Mỗi lần chạy đều được ghi lại, kể cả lần lỗi. Bảng kết quả 8 bài kiểm thử nằm ở file này. *(Mở `reports/test-results-checkpoint7.csv`.)*

### Nếu demo lỗi

1. Đọc to thông báo lỗi và bước lỗi.
2. Nói: "Phần chạy trực tiếp đang lỗi, em xin dùng log đã ghi trước ngày hôm nay."
3. Mở log trong `evidence/checkpoint7/tests/`, chỉ thời gian chạy trong log.

Không giới thiệu log ghi sẵn như kết quả chạy trực tiếp.

### Nếu thầy cô yêu cầu chạy một ca lỗi

```powershell
python src/run_pipeline.py --config config/khong_co.json
```

Lệnh trả lỗi ở bước `config`. Chạy lại `serve.py --day 17` để cho thấy kết quả cũ còn nguyên.

---

## Phần 3. Hỏi đáp

### Kiến trúc

**Dữ liệu tăng 100 lần thì nghẽn ở đâu?** Trước tiên là bước đếm khóa trùng, vì phải đưa khóa của mọi giao dịch qua shuffle. Sau đó là đọc CSV. Đây là suy luận, nhóm em chưa đo.

**Vì sao dùng Spark? Khi nào không cần?** Với 500 MB thì pandas hay DuckDB là đủ. Nhóm em dùng Spark để thực hành xử lý phân tán. Spark cần thiết khi dữ liệu vượt quá RAM của một máy.

**Vì sao Parquet, vì sao chia theo ngày?** Parquet chỉ đọc cột cần dùng. Người dùng lọc theo ngày và chỉ có 31 ngày. Chia theo tài khoản thì có hơn 6 triệu giá trị, sinh quá nhiều file nhỏ.

**Cần cập nhật sau 5 giây thì đổi gì?** Thêm nguồn event như Kafka, dùng Structured Streaming có checkpoint, khử trùng theo khóa trong một cửa sổ thời gian. Schema và quy tắc chất lượng giữ lại được.

**Tên đăng ký có "thời gian thực", sao lại bỏ?** Vì sản phẩm là xử lý theo lô. Nhóm em sửa tên cho đúng với phần đã làm.

### Tính đúng

**Số dòng trước và sau join có khác nhau không?** Không. Bảng tên loại có 5 dòng, khóa duy nhất. Ở Checkpoint 3, nhóm em đếm được 6.362.620 dòng cả trước lẫn sau. Từ Checkpoint 5, nhóm em tổng hợp trước rồi mới join.

**Vì sao Gold có 152 dòng, không phải 155?** Có 3 cặp ngày và loại không có giao dịch.

**Đối chiếu Gold với dữ liệu gốc thế nào?** Đọc lại CSV bằng Python thuần, tính 152 nhóm, 4 chỉ số mỗi nhóm, rồi so từng số.

**Chạy 3 lần có trùng output không?** Không. Mỗi lần ghi một thư mục mới, và `latest.json` chỉ trỏ tới một bản. Cùng dữ liệu thì bước nạp bỏ qua, không chép thêm.

**Đang chạy mà mất điện thì sao?** `latest.json` chưa đổi nên người dùng vẫn đọc bản cũ. Có điện thì chạy lại lệnh đó. Thư mục dở dang phải xóa tay. Nhóm em chưa thử đúng tình huống mất điện, chỉ thử lỗi sau khi ghi Gold.

**Mất worker thì sao?** Hệ thống chạy một máy nên chưa kiểm được. Trên cluster, Spark tính lại phân vùng bị mất.

### Hiệu năng

**Đo action nào, có warm-up không?** Phép đo cả pipeline tính từ lúc nạp đến lúc công bố, gồm ghi file thật. Mỗi bên bỏ một lần khởi động, sau đó chạy xen kẽ và đảo thứ tự.

**Vì sao cả pipeline gần như không nhanh hơn?** Thay đổi chỉ bỏ được một lượt phân loại CSV. Khởi động Spark, ghi Silver và các kiểm tra vẫn phải chạy.

**Vì sao thời gian chạy dao động?** Khi chậm thì mọi bước cùng chậm, kể cả bước băm file không dùng Spark. Vậy nguyên nhân là tốc độ chung của máy, không phải dữ liệu hay code. Nhóm em đã ghi RAM và thấy thiếu RAM không giải thích được. Còn chế độ nguồn, nhiệt độ và ứng dụng nền thì chưa kiểm.

**Có suy ra cho cluster được không?** Không. Đây là số đo trên một máy.

### Câu hỏi cá nhân

Mỗi người chuẩn bị bốn ý: phần mình làm, một đoạn code hoặc test để mở, một lỗi đã gặp, và nếu làm lại thì đổi gì. Gợi ý theo từng người: [dong-gop-ca-nhan.md](dong-gop-ca-nhan.md).

## Số liệu cần nhớ

| Nội dung | Số liệu |
|---|---:|
| Dung lượng, số cột, số ngày | 493,5 MB, 11 cột, 31 ngày |
| Tổng giao dịch / vụ gian lận | 6.362.620 / 8.213 (0,13%) |
| Tiền gian lận | 12,06 tỷ |
| Ngày 17: chuyển tiền / rút tiền | 320,9 triệu / 316,0 triệu, mỗi loại 160 vụ |
| Chuyển tiền và rút tiền | 43,5% số giao dịch, 100% số vụ |
| Quy tắc chất lượng / kiểm tra trước công bố | 7 / 19 |
| Gold | 152 dòng |
| Dữ liệu mẫu | 17 dòng: 8 nhận, 9 loại |
| Kiểm thử | 8/8 đạt |
| Speedup CP4 / CP5 | 1,14× / 5,47× |
| Cả pipeline: CP6 / đo lại CP7 | 1,03× / 1,02×, chưa kết luận nhanh hơn |
