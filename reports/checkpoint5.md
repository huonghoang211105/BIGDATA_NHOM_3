# Checkpoint 5 — Storage & Serving (Nhóm 3)

| Thông tin | Kết quả |
|---|---|
| Nhóm / thành viên | Nhóm 3: Hoàng Thị Diệu Hương, Nguyễn Thị Hằng My, Nguyễn Hoàng Dương, Thân Văn Dũng |
| Đề tài | Phát hiện gian lận tài chính trên PaySim |
| Commit | Chạy trên nền `512a0df` (evidence ghi mã cũ `51e8fc7`) cộng code CP5 lúc đó chưa commit (`git_dirty = true` trong `quality.json`). Commit nộp: `42d9bbd` (checkpoint 5) |
| Snapshot | SHA-256 `16910f90…4eea6b`, 493.534.783 bytes, 6.362.620 dòng, raw run `20261216T155609Z_e5844d19` |
| Trạng thái | **PASS 38/38** kiểm tra, test dữ liệu bẩn PASS |
| Evidence | [build](../evidence/checkpoint5/20261216T161143Z_724c6696/), [benchmark](../evidence/checkpoint5/bench_20261216T162000Z/), [log](../evidence/checkpoint5/_logs/) |

## A. Kiến trúc và quyết định lưu trữ

```text
BRONZE  data/raw/paysim/.../paysim_data.csv + manifest.json      CSV gốc, bất biến, kiểm SHA-256
   │  đọc schema cứng, FAILFAST; chuẩn hóa chữ; kiểm quy tắc
   ├──► REJECTS  output/storage/<build_id>/rejects               dòng lỗi + reject_reason
   ▼
SILVER  output/storage/<build_id>/silver/day_index=N/            Parquet Snappy, 1 dòng = 1 giao dịch
   │  groupBy(day_index, type), sau đó mới join tên loại
   ▼
GOLD    output/storage/<build_id>/gold/                          Parquet, 1 dòng = 1 ngày × 1 loại
   │  output/storage/latest.json chỉ đổi khi mọi kiểm tra PASS
   ▼
SERVING sql/*.sql qua src/serve.py                               chuyên viên giám sát rủi ro
```

| Câu hỏi | Quyết định |
|---|---|
| Workload | Đọc theo lô, lọc theo ngày, tổng hợp vài cột trên 6,36 triệu dòng; không cập nhật từng dòng |
| Định dạng | Parquet Snappy: đọc theo cột, giữ kiểu dữ liệu, nhỏ hơn CSV |
| Partition key | `day_index`: 31 giá trị và đúng bộ lọc của truy vấn. Không dùng `nameOrig` vì có hơn 6 triệu giá trị, sẽ sinh rất nhiều file nhỏ |
| Phương án chưa dùng | MongoDB/SQL: Gold chỉ 152 dòng, chưa có ứng dụng cần tra cứu liên tục. Lakehouse: snapshot cố định, chưa cần cập nhật hay ACID |
| Rủi ro file nhỏ | Các ngày lệch nhau mạnh: 272 đến 574.255 dòng, file 14 KB đến 22,6 MB. Đã ép mỗi ngày đúng 1 file |
| Rủi ro cập nhật, nhất quán | Chỉ hỗ trợ snapshot, một người ghi. Mỗi lần chạy ghi thư mục mới; `latest.json` giúp không đọc bản dở dang nhưng không phải giao dịch nguyên tử |

## B. Silver và Gold

**Silver**: 6.362.620 dòng, 31 file, 254.732.334 bytes. [Schema](../evidence/checkpoint5/20261216T161143Z_724c6696/schemas.txt), [dòng mẫu](../evidence/checkpoint5/20261216T161143Z_724c6696/sample_silver.json), [số dòng và bytes từng ngày](../evidence/checkpoint5/20261216T161143Z_724c6696/silver_files.csv).

- 11 cột gốc, thêm `hour_index` và `day_index`. Tiền dùng `DECIMAL(20,2)` để tổng không lệch.
- **Khóa `(step, nameOrig, nameDest)`.** PaySim không có mã giao dịch. Đo trên toàn bộ dữ liệu: `nameOrig` có 9.298 giá trị lặp, `(step, nameOrig)` còn 47 cặp trùng, bộ ba thì duy nhất.
- **Dòng bị loại sang rejects:** null, chuỗi rỗng, `step < 1`, tiền âm, cờ ngoài 0/1, loại giao dịch lạ, khóa trùng (cách ly mọi bản, không tự chọn bản đúng).
- **Giữ 16 dòng `amount = 0`**, vì cả 16 đều có nhãn gian lận.
- Sai kiểu dữ liệu (ví dụ chữ trong cột tiền) làm job dừng ngay do FAILFAST, không đi vào rejects.

PaySim có 0 dòng bị loại, nên dữ liệu thật không chứng minh được các quy tắc trên. [`tests/test_storage.py`](../tests/test_storage.py) dựng 5 dòng tốt và 9 dòng lỗi: cả 9 bị loại đúng lý do.

**Gold `daily_type`**: 152 dòng, 1 file, 7.968 bytes. [Toàn bộ bảng](../evidence/checkpoint5/20261216T161143Z_724c6696/gold_daily_type.csv).

| Cột | Công thức |
|---|---|
| `txn_count`, `total_amount` | `COUNT(*)`, `SUM(amount)` |
| `avg_amount` | `ROUND(AVG(amount), 2)` |
| `fraud_count`, `fraud_amount` | `SUM(isFraud)`, tổng `amount` của dòng có `isFraud = 1` |
| `fraud_rate_pct` | `fraud_count × 100 / txn_count`. Muốn gộp nhiều ngày phải tính lại từ tử và mẫu, không lấy trung bình cột này |

Gold có 152 dòng thay vì 31 × 5 = 155, vì có 3 cặp (ngày, loại) không phát sinh giao dịch.

## C. Serving

**Câu hỏi:** trong ngày 17, loại giao dịch nào gây thiệt hại gian lận lớn nhất? SQL: [`sql/risk_by_type.sql`](../sql/risk_by_type.sql).

| Loại | Giao dịch | Tổng tiền | Gian lận | Tiền gian lận | Tỷ lệ |
|---|---:|---:|---:|---:|---:|
| Chuyển tiền | 35.618 | 29.536.703.239,48 | 160 | 320.910.321,62 | 0,449211% |
| Rút tiền | 152.162 | 26.218.755.453,93 | 160 | 316.018.128,53 | 0,105151% |
| Thanh toán | 141.614 | 2.298.056.690,98 | 0 | 0 | 0% |
| Nạp tiền | 93.494 | 16.180.255.844,05 | 0 | 0 | 0% |
| Ghi nợ | 2.878 | 16.362.774,36 | 0 | 0 | 0% |

**Truy vấn thứ hai**, 5 ngày thiệt hại nhiều nhất ([`sql/top_fraud_days.sql`](../sql/top_fraud_days.sql)): ngày 17, 18, 29, 30, 19. Ngày 17 đứng đầu với 636.928.450,15.

Nhãn `isFraud` có sẵn trong dữ liệu mô phỏng. Tầng này thống kê gian lận đã gắn nhãn, chưa dự đoán giao dịch mới.

## D. Benchmark

**Giao thức:** cùng dữ liệu Silver (đã so hai chiều từng dòng trước khi đo), cùng schema khai báo, cùng truy vấn, cùng SparkSession, không cache. Mỗi phương án 1 warm-up bị loại, rồi 9 vòng đo xoay thứ tự. Thời gian gồm cả đọc và `collect()`.

**Môi trường:** Windows, Spark 3.5.9 `local[*]`, 16 CPU logic, driver 4g, Python 3.11, Java 17.

| Phương án | Codec | Bytes | File | Tiết kiệm so với CSV |
|---|---|---:|---:|---:|
| CSV | không nén | 548.948.596 | 8 | |
| Parquet phẳng | Snappy | 275.624.026 | 8 | 49,8% |
| Parquet theo ngày | Snappy | 254.732.334 | 31 | 53,6% |

**Truy vấn 1 ngày** (`day_index = 17`)

| Phương án | Median (s) | Min–max (s) | MiB đọc | Speedup |
|---|---:|---:|---:|---:|
| CSV | 1,3465 | 1,1572–3,6891 | 528,4 | 1,00 |
| Parquet phẳng | 0,2548 | 0,2189–0,5472 | 12,8 | 5,28 |
| Parquet theo ngày | 0,2461 | 0,2257–0,6745 | 2,7 | 5,47 |

**Truy vấn cả 31 ngày**

| Phương án | Median (s) | Min–max (s) | MiB đọc | Speedup |
|---|---:|---:|---:|---:|
| CSV | 6,2373 | 6,1309–6,4311 | 528,4 | 1,00 |
| Parquet phẳng | 2,4331 | 2,2459–2,5524 | 40,0 | 2,56 |
| Parquet theo ngày | 1,7949 | 1,6587–1,9342 | 40,0 | 3,48 |

Log từng lần: [`benchmark.csv`](../evidence/checkpoint5/bench_20261216T162000Z/benchmark.csv). Plan: `plan_*.txt` cùng thư mục.

**Diễn giải**

- Parquet nhanh hơn CSV ở cả hai truy vấn và cả hai phiên đo. `ReadSchema` của cả hai cùng liệt kê đúng các cột cần, nhưng CSV vẫn phải đọc hết 528 MiB vì là file văn bản theo dòng.
- Bản theo ngày có `PartitionFilters: day_index = 17`, đọc 2,7 MiB thay vì 12,8 MiB của bản phẳng (giảm 79%).
- **Với truy vấn 1 ngày, không kết luận được** bản theo ngày nhanh hơn bản phẳng: khoảng thời gian chồng nhau, và ở phiên đối chiếu bản phẳng còn nhanh hơn chút (0,59 s so với 0,65 s). Lợi ích đã chứng minh là lượng dữ liệu đọc.
- Với truy vấn cả kỳ, bản theo ngày nhanh hơn bản phẳng dù đọc cùng số MiB. Hai bản khác số file và thứ tự dòng; nhóm chưa tách riêng nguyên nhân.

**Giới hạn**

- Tốc độ máy thay đổi khi đo: từ vòng 7–8 của truy vấn 1 ngày, thời gian tăng khoảng 2 lần. Nguyên nhân chưa xác định. Vì vậy không so thời gian tuyệt đối giữa hai truy vấn.
- Phiên đối chiếu [`bench_20261216T161507Z`](../evidence/checkpoint5/bench_20261216T161507Z/) (5 vòng, nhiễu hơn) cho speedup bản theo ngày 4,74 và 2,78. Chiều kết luận giống, độ lớn thì không ổn định.
- CSV và Parquet khác cả định dạng lẫn codec. OS cache ấm. Kết quả local không đại diện cho cluster.

## E. Correctness và rerun

| Kiểm tra | Kết quả |
|---|---|
| Input = accepted + rejected | 6.362.620 = 6.362.620 + 0 |
| Silver: null / khóa | 0 null, khóa duy nhất |
| Gold: grain | 152 nhóm duy nhất |
| Gold = Silver | 6.362.620 giao dịch; tiền 1.144.392.944.759,77; 8.213 gian lận |
| Gold = tính lại từ Bronze bằng Python thuần, không dùng Spark | 152 nhóm × 4 KPI khớp |
| Gold = kết quả CP3 đã lưu trong Git | 50 dòng, 0 ô khác |
| Serving = cùng SQL trên KPI tính lại từ Silver | 2/2 truy vấn khớp |
| Rerun: `20261216T161143Z_724c6696` và `20261216T161254Z_610d66e1` | Silver, Gold, rejects giống hệt (`exceptAll` hai chiều) |
| Bronze trước và sau | SHA-256 không đổi |

Chi tiết: [`quality.json`](../evidence/checkpoint5/20261216T161143Z_724c6696/quality.json).

## F. Quyết định và bước tiếp

**Giữ** Parquet Snappy, Silver chia theo `day_index`, Gold một file. Nếu dữ liệu không tăng thêm, chia theo tuần hoặc không chia cũng hợp lý, vì file trung bình chỉ 8,2 MB.

**Nếu dữ liệu tăng 100 lần** (ước tính theo tỉ lệ, chưa đo): Silver khoảng 25 GB, ngày lớn nhất khoảng 2,3 GB. Vẫn chia theo ngày nhưng mỗi ngày tách thành nhiều file 128–512 MB và chạy trên cluster.

| Việc tiếp theo | Phụ trách (đề xuất, nhóm xác nhận) |
|---|---|
| Buổi 13: phát lại PaySim theo `step` qua Kafka làm nguồn event | Dương |
| Giữ schema Silver làm hợp đồng dữ liệu, chống trùng theo khóa | Hằng My |
| Ghi luồng vào Silver, cập nhật Gold theo ngày; mục tiêu độ trễ thử nghiệm dưới 1 phút | Dũng |
| Buổi 14: tích hợp, kịch bản demo | Hương |

**Exit ticket**

1. *Lựa chọn lưu trữ quan trọng nhất?* Silver dạng Parquet chia theo `day_index`, khớp với cách người dùng lọc.
2. *Kết quả benchmark đáng tin nhất?* Dung lượng và MiB đọc, vì giống nhau ở cả hai phiên. Thời gian phụ thuộc trạng thái máy.
3. *Rủi ro còn lại?* Chưa hỗ trợ cập nhật từng giao dịch và nhiều người ghi cùng lúc.
4. *Bước tiếp theo?* Nguồn event cho Buổi 13 như bảng trên.
