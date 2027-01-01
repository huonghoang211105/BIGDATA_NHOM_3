# Kiến thức đồ án từ đầu đến cuối — ôn vấn đáp Nhóm 3

Tài liệu gom kiến thức trong slide Checkpoint 4, 5, 6, 7 và báo cáo Checkpoint 2, 3, xếp theo đường đi của dữ liệu.
File chạy demo được giải thích riêng ở [giai-thich-file-demo.md](giai-thich-file-demo.md).

**Cách học:** đọc mục 1 và 2 để nắm toàn cảnh, học mục 3 đến 9 theo thứ tự, rồi che đáp án ở mục 12 để tự hỏi.
Nếu chỉ còn 30 phút: học mục 1, 10, 11 và phần câu hỏi ở mục 12.

**Mục lục**

1. [Đồ án trong một phút](#1-đồ-án-trong-một-phút)
2. [Hành trình 7 checkpoint](#2-hành-trình-7-checkpoint)
3. [Bài toán và dữ liệu](#3-bài-toán-và-dữ-liệu)
4. [Kiến trúc](#4-kiến-trúc)
5. [Nạp dữ liệu (CP2)](#5-nạp-dữ-liệu-cp2)
6. [Xử lý bằng Spark (CP3)](#6-xử-lý-bằng-spark-cp3)
7. [Lưu trữ và truy vấn (CP5)](#7-lưu-trữ-và-truy-vấn-cp5)
8. [Đo và tối ưu hiệu năng (CP4, CP5, CP6)](#8-đo-và-tối-ưu-hiệu-năng-cp4-cp5-cp6)
9. [Kiểm thử, giám sát, phục hồi (CP6, CP7)](#9-kiểm-thử-giám-sát-phục-hồi-cp6-cp7)
10. [Kết quả và giới hạn](#10-kết-quả-và-giới-hạn)
11. [Số liệu phải thuộc và chỗ dễ nói sai](#11-số-liệu-phải-thuộc-và-chỗ-dễ-nói-sai)
12. [Câu hỏi vấn đáp](#12-câu-hỏi-vấn-đáp)
13. [Tra cứu: kiến thức nào nằm ở slide nào](#13-tra-cứu-kiến-thức-nào-nằm-ở-slide-nào)

---

## 1. Đồ án trong một phút

> Nhóm em xây dựng một pipeline Spark xử lý theo lô trên dữ liệu PaySim gồm 6.362.620 giao dịch. Pipeline kiểm tra file nguồn, làm sạch, tổng hợp thành bảng 152 dòng theo ngày và loại giao dịch, rồi trả lời câu hỏi: **mỗi ngày, loại giao dịch nào gây thiệt hại gian lận lớn nhất?** Kết quả chỉ được công bố khi qua đủ 19 kiểm tra. Nếu có lỗi, người dùng vẫn thấy bản đúng trước đó.

Bốn ý cần nhớ:

| Ý | Nội dung |
|---|---|
| Là gì | Pipeline **batch**, thống kê gian lận theo nhãn có sẵn |
| Không là gì | Không phải thời gian thực, không phải mô hình dự đoán gian lận |
| Cho ai | Chuyên viên giám sát rủi ro, cần biết nên kiểm tra ở đâu trước |
| Điểm mạnh | Số đúng khi đối chiếu độc lập, chạy lại giống hệt, lỗi không lọt ra ngoài |

---

## 2. Hành trình 7 checkpoint

| CP | Làm gì | Kết quả chính | File chính |
|---|---|---|---|
| 1 | Chọn đề tài, dữ liệu, kiến trúc | PaySim | |
| 2 | Môi trường, nạp dữ liệu, vùng raw | Manifest, SHA-256, chạy lại không nhân đôi | `src/ingest_paysim.py` |
| 3 | Xử lý bằng Spark | 6.362.620 dòng thành 152 nhóm | `src/pipeline.py` |
| 4 | Đo và tối ưu | Kiểm dòng trùng bằng hash, 1,14× | `src/quality_report.py`, `src/benchmark.py` |
| 5 | Lưu trữ và truy vấn | Silver, Gold, CSV sang Parquet 5,47× | `src/storage_common.py`, `src/storage_pipeline.py`, `src/serve.py` |
| 6 | Tích hợp, kiểm thử | Một lệnh chạy hết, 8/8 test đạt | `src/run_pipeline.py`, `tests/test_e2e.py` |
| 7 | Báo cáo, bảo vệ | Chạy lại test và benchmark trên bản chốt | Slide 10 trang |

`src/pipeline.py` là pipeline của CP3 và CP4. Demo cuối kỳ dùng `src/run_pipeline.py`, gọi phần lưu trữ của CP5. Hai file này khác nhau, đừng nhầm.

---

## 3. Bài toán và dữ liệu

### 3.1. Bài toán

6.362.620 giao dịch chỉ có 8.213 vụ gian lận, khoảng 0,13%. Không thể kiểm tra đều tay, nên cần biết ngày nào và loại nào rủi ro nhất.

- **Yêu cầu chức năng:** nạp có kiểm nguồn gốc; tách dòng lỗi kèm lý do; tính số giao dịch, tổng tiền, số vụ và tiền gian lận; truy vấn theo ngày.
- **Yêu cầu phi chức năng:** chạy trên một máy trong khoảng một đến hai phút; tổng tiền khớp tuyệt đối; lỗi thì dừng và giữ bản cũ.

### 3.2. Dataset PaySim

- Nguồn: Kaggle `ealaxi/paysim1`, giấy phép CC BY-SA 4.0. Đây là dữ liệu **mô phỏng** giao dịch tiền di động.
- Một file CSV 493.534.783 bytes (493,5 MB), 11 cột, 31 ngày.
- Một dòng là một giao dịch. **Không có mã giao dịch.**

| Cột | Ý nghĩa |
|---|---|
| `step` | Giờ mô phỏng, từ 1 đến 743 |
| `type` | CASH_IN, CASH_OUT, DEBIT, PAYMENT, TRANSFER |
| `amount` | Số tiền |
| `nameOrig`, `oldbalanceOrg`, `newbalanceOrig` | Tài khoản gửi, số dư trước và sau |
| `nameDest`, `oldbalanceDest`, `newbalanceDest` | Tài khoản nhận, số dư trước và sau |
| `isFraud` | Nhãn gian lận, 1 là gian lận |
| `isFlaggedFraud` | Cờ do hệ thống mô phỏng đánh dấu |

Cột suy ra từ `step`:

- `day_index = floor((step − 1) / 24) + 1`. Ví dụ step 24 là ngày 1, step 25 là ngày 2.
- `hour_index = (step − 1) mod 24`. Ví dụ step 24 là giờ 23, step 25 là giờ 0.

### 3.3. 5V

| V | Ở đồ án này |
|---|---|
| Volume | 6.362.620 dòng, 493,5 MB. Một máy vẫn xử lý được |
| Velocity | File tĩnh, chưa có luồng dữ liệu |
| Variety | Một bảng có cấu trúc |
| Veracity | Gian lận rất hiếm, nên phải đối soát từng tổng |
| Value | Biết nên kiểm tra loại giao dịch nào trước |

### 3.4. Chất lượng dữ liệu

- 0 null, 0 khóa trùng, 0 dòng bị loại.
- Có 16 giao dịch 0 đồng. Nhóm **giữ lại** vì cả 16 đều là gian lận; xóa đi sẽ làm sai số vụ.
- Dữ liệu thật quá sạch nên không chứng minh được quy tắc có hoạt động. Vì vậy nhóm tự viết 17 dòng mẫu, trong đó 9 dòng lỗi.

---

## 4. Kiến trúc

```text
PaySim CSV ─► BRONZE ─────────► SILVER ──────────► GOLD ─────────► QUALITY GATE ─► SERVING
              bản gốc +         dữ liệu sạch       152 dòng        19 kiểm tra     Spark SQL
              manifest          Parquet theo ngày  ngày × loại     latest.json     serve.py
                                   │
                                   └─► REJECTS: dòng lỗi kèm lý do
```

### 4.1. Kiến trúc nhiều tầng (Medallion)

| Tầng | Chứa gì | Một dòng là | Vì sao cần |
|---|---|---|---|
| **Bronze** | File CSV gốc và manifest | Một giao dịch gốc | Không ai sửa, luôn tính lại được từ đầu |
| **Silver** | Dữ liệu đã kiểm, Parquet | Một giao dịch sạch | Dùng chung cho mọi phân tích |
| **Gold** | Chỉ số nghiệp vụ | Một ngày × một loại | Truy vấn nhanh, chỉ 152 dòng |
| **Serving** | Câu SQL trên Gold | | Trả lời người dùng |

**Grain** là "một dòng đại diện cho cái gì". Xác định sai grain thì cộng tiền sẽ sai.

### 4.2. Batch hay streaming

| | Batch (nhóm chọn) | Streaming |
|---|---|---|
| Dữ liệu | File tĩnh, xử lý cả lô | Sự kiện đến liên tục |
| Được | Dễ tái lập, dễ đối soát, ít thành phần phải vận hành | Báo gần như ngay lập tức |
| Mất | Không báo được gian lận ngay khi xảy ra | Cần Kafka, checkpoint, xử lý dữ liệu đến muộn |

Lý do chọn batch: câu hỏi là thống kê theo ngày và dữ liệu là một file tĩnh. Kafka từng nằm trong kế hoạch cuối CP5 nhưng **chưa triển khai**.

Nếu được hỏi về streaming, cần biết bốn từ:

- **Kafka:** nơi nhận và giữ sự kiện.
- **Offset:** vị trí đã đọc tới trong luồng.
- **Checkpoint:** trạng thái đã lưu để khởi động lại đúng chỗ.
- **Watermark:** ngưỡng chờ dữ liệu đến muộn.

### 4.3. Quality gate và `latest.json`

- Mỗi lần chạy ghi vào **thư mục mới**, không ghi đè bản cũ.
- `latest.json` là con trỏ cho biết bản nào đang phục vụ.
- Đủ 19 kiểm tra đạt thì con trỏ mới đổi. Sai một kiểm tra thì chương trình trả exit 1, ghi log FAILED và con trỏ giữ nguyên.

19 kiểm tra chia thành: 2 kiểm Bronze, 13 kiểm trong bước build, 4 kiểm truy vấn.

---

## 5. Nạp dữ liệu (CP2)

| Khái niệm | Giải thích | Trong đồ án |
|---|---|---|
| **Snapshot** | Một bản dữ liệu cố định | Nhận diện bằng SHA-256 `16910f90…4eea6b` |
| **SHA-256** | Mã băm của nội dung file. Sửa một byte thì mã khác hẳn | So với `metadata/source.json` |
| **Manifest** | Lý lịch của file: nguồn, thời điểm nạp, số byte, mã băm, đường dẫn | `metadata/manifest.json` |
| **Lineage** | Truy được kết quả đến từ dữ liệu nào | `raw_run_id` ghi trong mỗi lần chạy |
| **Immutable** | Dữ liệu gốc không bị sửa | Chép nguyên từng byte |
| **Idempotent** | Chạy nhiều lần, kết quả như chạy một lần | Gặp bản trùng thì `SKIPPED_DUPLICATE` |

**Trình tự nạp:**

1. Kiểm file nguồn: tồn tại, không rỗng, đủ 11 cột, đúng SHA-256.
2. Nếu đã có bản cùng SHA-256 thì bỏ qua, không chép.
3. Nếu chưa có: chép ra file tạm `.part`, kiểm lại bản chép, rồi mới đổi tên.
4. Ghi manifest và lịch sử. Nếu lỗi thì xóa thư mục dở dang.

---

## 6. Xử lý bằng Spark (CP3)

### 6.1. Khái niệm Spark cần nắm

| Khái niệm | Giải thích ngắn |
|---|---|
| **Driver / executor** | Driver lập kế hoạch, executor làm việc. Chế độ `local[*]` gộp cả hai trên một máy, dùng mọi nhân CPU |
| **Transformation / action** | `filter`, `join`, `groupBy` chỉ mô tả việc cần làm. `count`, `collect`, `write` mới thực sự chạy |
| **Lazy evaluation** | Spark chờ tới action mới tính. Vì vậy đo thời gian phải đo action |
| **Job → stage → task** | Một action sinh ít nhất một job. Job chia thành stage tại chỗ shuffle. Mỗi task xử lý một partition |
| **Shuffle (Exchange)** | Chuyển dữ liệu để các dòng cùng khóa về cùng chỗ. Tốn đĩa và mạng, thường là chỗ chậm nhất |
| **Partial aggregation** | Gộp trước trong từng task để giảm lượng shuffle. Vô ích nếu mọi khóa đều khác nhau |
| **Spill** | Hết bộ nhớ nên phải ghi tạm ra đĩa |
| **Broadcast join** | Gửi bảng nhỏ tới mọi nơi, nên bảng lớn không phải shuffle |
| **AQE** | Spark tự chỉnh kế hoạch lúc chạy, ví dụ gộp 200 partition shuffle nhỏ lại |
| **Persist** | Giữ kết quả trung gian để không phải tính lại |
| **Physical plan** | Kế hoạch chạy thật, xem bằng `explain("formatted")` |

### 6.2. Đọc dữ liệu an toàn

- **Khai báo schema trước**, không để Spark tự đoán.
- **FAILFAST:** gặp giá trị sai kiểu thì dừng ngay, không âm thầm đổi thành null.
- **DECIMAL(20,2) cho tiền:** số thực `double` có sai số làm tròn, DECIMAL thì cộng chính xác. Nhờ vậy so tổng tiền bằng dấu bằng tuyệt đối.

### 6.3. Bốn bước biến đổi của CP3

1. **T1 chuẩn hóa:** xóa khoảng trắng, viết hoa `type`.
2. **T2 kiểm hợp lệ:** tách dòng vi phạm.
3. **T3 suy ra cột:** `day_index`, `hour_index`, `log_amount`.
4. **T4 chọn cột:** giữ đúng cột cần, giữ grain một giao dịch.

### 6.4. Bảy quy tắc chất lượng (bản CP5 đến CP7)

| # | Tên trong code | Loại khi |
|---|---|---|
| 1 | `null_value` | Có cột bị null |
| 2 | `blank_text` | `type` hoặc tên tài khoản rỗng |
| 3 | `step_below_1` | `step < 1` |
| 4 | `negative_amount` | Số tiền âm |
| 5 | `bad_flag` | Cờ gian lận khác 0 và 1 |
| 6 | `unknown_type` | Loại giao dịch không có trong bảng danh mục |
| 7 | `duplicate_key` | Khóa giao dịch bị trùng |

Phân biệt hai kiểu lỗi:

- **Vi phạm quy tắc:** dòng đó vào `rejects`, job chạy tiếp.
- **Sai kiểu dữ liệu hoặc sai SHA-256:** cả job dừng.

Khóa trùng thì cách ly **mọi** bản, vì không có căn cứ để chọn bản nào đúng.

### 6.5. Khóa giao dịch

PaySim không có mã giao dịch nên nhóm phải tìm khóa:

- `nameOrig`: 9.298 giá trị bị lặp.
- `(step, nameOrig)`: còn 47 cặp trùng.
- `(step, nameOrig, nameDest)`: **duy nhất 100%**, nên được chọn.

### 6.6. Join và tổng hợp

Bảng danh mục (dimension) có 5 dòng: mã loại, tên tiếng Việt, nhóm luồng tiền. Quan hệ là nhiều giao dịch ứng với một loại.

**Nguy cơ:** nếu khóa `type` trong bảng danh mục bị trùng, mỗi giao dịch sẽ bị nhân lên và tổng tiền sai.

| | CP3 | CP5 trở đi |
|---|---|---|
| Thứ tự | Join trước, tổng hợp sau | **Tổng hợp trước, join sau** |
| Bảo vệ | Kiểm khóa duy nhất, đếm dòng trước và sau join đều 6.362.620 | Join chỉ chạm 152 dòng đã tổng hợp, nên không thể nhân giao dịch |

### 6.7. Chỉ số trong Gold

| Cột | Công thức |
|---|---|
| `txn_count` | Đếm giao dịch |
| `total_amount`, `avg_amount` | Tổng và trung bình số tiền |
| `fraud_count` | Tổng `isFraud` |
| `fraud_amount` | Tổng tiền của các dòng có `isFraud = 1` |
| `fraud_rate_pct` | `fraud_count / txn_count × 100` |

**Không lấy trung bình `fraud_rate_pct` của nhiều ngày**, vì số giao dịch mỗi ngày khác nhau. Phải cộng tử, cộng mẫu rồi chia lại.

**Vì sao 152 dòng mà không phải 31 × 5 = 155?** Ngày 31 chỉ có chuyển tiền và rút tiền, thiếu 3 loại còn lại.

### 6.8. Shuffle nằm ở đâu

Trong pipeline cuối, ba chỗ chính là:

1. Đếm khóa trùng.
2. Chia lại dữ liệu theo ngày khi ghi Silver.
3. `groupBy` ngày và loại để ra Gold.

Join với bảng 5 dòng dùng broadcast nên không shuffle bảng giao dịch. Một số kiểm tra dùng `distinct` cũng có shuffle.

---

## 7. Lưu trữ và truy vấn (CP5)

### 7.1. CSV và Parquet

| | CSV | Parquet |
|---|---|---|
| Cách lưu | Theo dòng, dạng chữ | Theo cột, nhị phân |
| Kiểu dữ liệu | Không giữ | Có schema kèm theo |
| Chỉ cần 3 cột | Vẫn đọc cả file | Chỉ đọc 3 cột (**column pruning**) |
| Nén | Nhóm để không nén | Snappy, nén và giải nén nhanh |
| Dung lượng đo được | 548,9 MB | 254,7 MB, nhỏ hơn 53,6% |

### 7.2. Chia thư mục theo ngày

Silver có 31 thư mục `day_index=N`, mỗi ngày đúng một file. Truy vấn ngày 17 chỉ mở thư mục ngày 17. Việc này gọi là **partition pruning**.

- Chọn `day_index` vì người dùng lọc theo ngày và chỉ có 31 giá trị.
- Không chọn `nameOrig` vì có hơn 6 triệu giá trị, sẽ sinh hàng triệu file nhỏ.
- **Small-file problem:** nhiều file nhỏ làm tốn công mở file và quản lý. Ở đây file nhỏ nhất 14 KB (ngày 31), lớn nhất 22,6 MB.

> Partition thư mục là cách chia file trên đĩa. Partition của Spark là phần dữ liệu một task xử lý. Hai khái niệm khác nhau.

### 7.3. Ba từ trong physical plan

| Từ | Nghĩa |
|---|---|
| `ReadSchema` | Những cột cần đọc |
| `PartitionFilters` | Lọc theo thư mục, bỏ hẳn file không liên quan |
| `PushedFilters` | Điều kiện được đẩy xuống lúc đọc file |

Bản chia theo ngày có `PartitionFilters: day_index = 17`. Bản Parquet phẳng chỉ có `PushedFilters`.

### 7.4. Vì sao không dùng công nghệ khác

| Công nghệ | Hợp khi | Vì sao chưa cần |
|---|---|---|
| MongoDB, NoSQL | Ứng dụng tra cứu liên tục | Gold chỉ 152 dòng |
| SQL database | Cập nhật từng dòng, ràng buộc, giao dịch | Workload là đọc theo lô |
| Delta Lake, Iceberg (Lakehouse) | Cần cập nhật, ACID, nhiều người ghi | Snapshot cố định, một tiến trình ghi |

**ACID** là bốn tính chất giúp giao dịch dữ liệu an toàn: nguyên tử, nhất quán, cô lập, bền vững.

### 7.5. Hai truy vấn phục vụ

- `sql/risk_by_type.sql`: trong một ngày, loại nào thiệt hại nhiều nhất.
- `sql/top_fraud_days.sql`: 5 ngày thiệt hại nhiều nhất.

Kết quả ngày 17:

| Loại | Giao dịch | Gian lận | Tiền gian lận | Tỷ lệ |
|---|---:|---:|---:|---:|
| Chuyển tiền | 35.618 | 160 | 320.910.322 | 0,449% |
| Rút tiền | 152.162 | 160 | 316.018.129 | 0,105% |
| Thanh toán | 141.614 | 0 | 0 | 0% |
| Nạp tiền | 93.494 | 0 | 0 | 0% |
| Ghi nợ | 2.878 | 0 | 0 | 0% |

Năm ngày thiệt hại nhiều nhất: 17, 18, 29, 30, 19. Ngày 17 đứng đầu với 636.928.450.

---

## 8. Đo và tối ưu hiệu năng (CP4, CP5, CP6)

### 8.1. Cách đo công bằng

| Nguyên tắc | Lý do |
|---|---|
| Cùng dữ liệu, máy, cấu hình | Chỉ khác đúng thứ cần so |
| Một thử nghiệm đổi một thứ | Biết chắc nguyên nhân |
| Bỏ lần chạy khởi động (warm-up) | Lần đầu chậm do nạp JVM và đệm đĩa |
| Chạy xen kẽ hai bên | Máy nhanh hay chậm thì hai bên chịu như nhau |
| Lấy **trung vị** | Ít bị một lần chạy bất thường kéo lệch |
| So với độ dao động | Chênh lệch nhỏ hơn dao động thì không kết luận |
| Kiểm kết quả giống hệt | Nhanh mà sai thì vô nghĩa |

Hai công thức hay nhầm:

- **Speedup** = thời gian trước / thời gian sau. Ví dụ 154,751 / 135,565 = **1,14×**.
- **Tỷ lệ giảm thời gian** = (trước − sau) / trước. Ví dụ trên là **12,4%**.

### 8.2. CP4: kiểm dòng trùng bằng hash

**Quy trình:** baseline → tìm bottleneck → giả thuyết → thay đổi → đo lại → quyết định.

**Bottleneck:** đếm dòng trùng bằng `groupBy` cả 11 cột.

- Mọi dòng đều khác nhau nên không gộp trước được. Cả 6.362.620 dòng phải đi qua shuffle.
- Shuffle 413,7 MiB và là nơi duy nhất bị spill (815 MiB ra đĩa).

**Thay đổi:**

1. Tính `xxhash64` của cả dòng thành một số 8 byte, rồi `groupBy` số đó.
2. Không có hash nào lặp thì chắc chắn không có dòng trùng, vì hai dòng giống nhau luôn cùng hash.
3. Nếu có hash lặp thì kiểm lại đủ 11 cột trên riêng các dòng đó. Bước này loại trường hợp **va chạm hash**: hai dòng khác nhau nhưng cùng hash.

**Kết quả** (5 lần đo mỗi bên):

| | Trước | Sau | Thay đổi |
|---|---:|---:|---:|
| Runtime trung vị | 154,751 s | 135,565 s | 1,14×, giảm 12,4% |
| Chặng kiểm trùng | 38,4 s | 17,4 s | giảm 54,7% |
| Shuffle | 413,8 MiB | 67,6 MiB | giảm 83,7% |
| Spill ra đĩa | 815,2 MiB | 217,0 MiB | giảm 73,4% |

**Quyết định: KEEP.** Chênh 19,2 s lớn hơn dao động của baseline 13,2 s, hai khoảng đo không chồng nhau, 283/283 kiểm tra đạt.

Giả thuyết chỉ đúng một phần: spill giảm mạnh nhưng chưa về 0. Số dòng shuffle không giảm, chỉ mỗi dòng nhỏ đi.

### 8.3. CP5: CSV, Parquet phẳng, Parquet theo ngày

| Phương án | MB / số file | Truy vấn 1 ngày | Truy vấn 31 ngày | MiB đọc cho 1 ngày |
|---|---|---:|---:|---:|
| CSV | 548,9 / 8 | 1,35 s | 6,24 s | 528,4 |
| Parquet phẳng | 275,6 / 8 | 0,25 s | 2,43 s | 12,8 |
| Parquet theo ngày | 254,7 / 31 | 0,25 s | 1,79 s | **2,7** |

- So với CSV: nhanh hơn **5,47×** với một ngày, 3,48× với cả kỳ. Phiên đối chiếu cho 4,74× và 2,78×, cùng chiều nhưng khác độ lớn.
- **Không kết luận được** bản theo ngày nhanh hơn bản phẳng ở truy vấn một ngày, vì khoảng đo chồng nhau. Lợi ích chắc chắn là lượng dữ liệu đọc.
- CSV không nén còn Parquet dùng Snappy, nên kết quả gồm cả tác dụng của định dạng lẫn nén.

### 8.4. CP6 và CP7: cả pipeline

**Thay đổi:** bản cũ phân loại CSV hai lần, để ghi Silver và để ghi rejects. Bản mới dùng `persist` để chỉ phân loại một lần.

| Phiên | Trước | Sau | Speedup | Nhận xét |
|---|---:|---:|---:|---|
| CP6, 5 vòng | 46,715 s | 45,363 s | 1,03× | Nhanh hơn 5/5 vòng, khoảng đo chồng nhau |
| CP7 đo lại, 3 vòng | 96,799 s | 95,203 s | 1,02× | Chỉ nhanh hơn 1/3 vòng |

**Kết luận: chưa chứng minh được cả pipeline nhanh hơn.** Nhóm giữ thay đổi vì kết quả giống hệt và code thêm rất ít.

**Vì sao CP7 chậm gấp đôi CP6?** Mọi bước cùng chậm, kể cả băm file không dùng Spark, nên là tốc độ chung của máy lúc đó. Vì vậy chỉ so các lần đo trong cùng một phiên.

> Ba phép đo khác phạm vi và khác máy. **Không nhân hay cộng dồn** 1,14× với 5,47×.

---

## 9. Kiểm thử, giám sát, phục hồi (CP6, CP7)

### 9.1. Ba cấp kiểm thử

- **Unit / data:** kiểm từng quy tắc, từng hàm.
- **Integration:** kiểm hai tầng nối với nhau có khớp không.
- **End-to-end:** chạy từ nguồn đến kết quả, so với kết quả mong đợi.

**Fixture** là dữ liệu mẫu cố định, đủ nhỏ để tính tay. Của nhóm là 17 dòng.

### 9.2. Tám bài kiểm thử, 8/8 đạt

| Mã | Kiểm gì | Kết quả đo được |
|---|---|---|
| T01 | Chạy bình thường | Gold và 2 truy vấn bằng kết quả tính tay |
| T02 | Chất lượng | 9/9 dòng lỗi bị loại đúng lý do; sai kiểu thì dừng |
| T03 | Đối soát | 17 = 8 + 9; tổng tiền Silver = Gold = 2.851,10 |
| T04 | Chạy lại | Không nhân đôi, ba bảng giống hệt |
| T05 | Gây lỗi | 4/4 lỗi trả exit 1, bản đang phục vụ không đổi |
| T06 | Phục hồi | Khôi phục đầu vào, chạy lại giống hệt T01 |
| T03-full | PaySim đầy đủ | 152 nhóm × 4 chỉ số khớp bản tính lại không dùng Spark |
| T04-full | PaySim đầy đủ | Hai lần chạy giống hệt |

**Bốn lỗi của T05:** thiếu file, cấu hình hỏng, dữ liệu bị sửa, tổng tiền lệch. Lỗi cuối xảy ra **sau khi Gold đã ghi xong**, nên chứng minh được bản sai không lọt ra ngoài.

### 9.3. Đối soát và so sánh

- **Reconciliation:** vào = nhận + loại; tổng Silver = tổng Gold.
- **Đối chiếu độc lập:** tính lại 152 nhóm từ CSV bằng Python thuần, không dùng chung code với Spark.
- **`exceptAll` hai chiều:** tìm dòng có ở A mà không ở B và ngược lại, tính cả số lần lặp. Hai chiều đều rỗng thì hai bảng giống hệt. Chỉ đếm số dòng là chưa đủ.

### 9.4. Giám sát

Mỗi lần chạy, kể cả lỗi, ghi một dòng vào `logs/pipeline_runs.jsonl`: mã chạy, trạng thái, thời gian từng bước, số dòng nhận và loại, lỗi, mã băm của code. Xem nhanh bằng `--status`.

### 9.5. Lỗi thật nhóm đã gặp

| Mã | Lỗi | Cách sửa |
|---|---|---|
| I07 | Nạp A, B rồi lại A thì con trỏ vẫn ở B | Trỏ lại manifest khi bỏ qua bản trùng |
| I08 | Ghi đè thẳng `latest.json`, hỏng giữa chừng thì không đọc được | Ghi file tạm rồi `os.replace` |
| I09 | Manifest trong Git trỏ tới dữ liệu của máy khác | Kiểm file có thật trước khi giữ con trỏ |
| I04 | Runtime dao động | Còn mở; đã khoanh vùng là tốc độ chung của máy |
| I03 | Tên đề tài có "thời gian thực" | Đã bỏ cụm này, chờ giảng viên xác nhận |

Mức lỗi: **P0** chặn demo hoặc sai kết quả, **P1** nghiêm trọng, **P2** nhỏ. Hiện không có P0.

---

## 10. Kết quả và giới hạn

**Kết quả**

- Toàn bộ 8.213 vụ gian lận, 12,06 tỷ, nằm ở chuyển tiền (4.097 vụ) và rút tiền (4.116 vụ).
- Hai loại này chiếm 43,5% số giao dịch. Chỉ cần kiểm 43,5% là bao hết gian lận trong PaySim.
- Ngày 17 thiệt hại cao nhất.
- Ngày 31 cả 272 giao dịch đều là gian lận, dấu hiệu rõ của dữ liệu mô phỏng.

**Giới hạn**

- Dữ liệu mô phỏng, chưa áp dụng thẳng cho ngân hàng được.
- Chạy một máy, một tiến trình ghi, chưa thử trên cluster.
- Thống kê nhãn có sẵn, chưa dự đoán giao dịch mới.
- Xử lý theo lô, chưa có streaming.

**Nếu dữ liệu tăng 100 lần** (khoảng 50 GB, suy luận, chưa đo): chuyển nguồn sang Parquet, chạy cluster, kiểm shuffle ở bước tìm khóa trùng trước tiên, và tách mỗi ngày thành nhiều file 128 đến 512 MB.

---

## 11. Số liệu phải thuộc và chỗ dễ nói sai

| Nội dung | Số |
|---|---:|
| Giao dịch / gian lận | 6.362.620 / 8.213 (0,13%) |
| Dung lượng, cột, ngày | 493,5 MB, 11, 31 |
| Tổng tiền | 1.144.392.944.759,77 |
| Tiền gian lận | 12,06 tỷ |
| Gold | 152 dòng |
| Silver | 31 file, 254,7 MB |
| Quy tắc / kiểm tra công bố / test | 7 / 19 / 8 |
| Dữ liệu mẫu | 17 dòng = 8 nhận + 9 loại |
| Speedup CP4 / CP5 / CP6 / CP7 | 1,14× / 5,47× / 1,03× / 1,02× |
| Ngày 17: chuyển tiền / rút tiền | 320,9 / 316,0 triệu |

**Chỗ dễ nói sai**

| Đừng nói | Hãy nói |
|---|---|
| "Hệ thống phát hiện gian lận mới" | "Hệ thống thống kê gian lận theo nhãn có sẵn" |
| "Hệ thống thời gian thực" | "Hệ thống xử lý theo lô" |
| "Pipeline nhanh hơn 1,03 lần" | "Đo được 1,03× nhưng chưa chứng minh là nhanh hơn" |
| "Nhanh hơn 12,4 lần" hoặc "speedup 12,4%" | "Speedup 1,14×, tức giảm 12,4% thời gian" |
| "Chia theo ngày nhanh hơn Parquet phẳng" | "Với truy vấn một ngày, nó đọc ít hơn: 2,7 so với 12,8 MiB; thời gian thì chưa kết luận" |
| "Bản mới chỉ đọc CSV một lần" | "Bản mới chỉ **phân loại** CSV một lần" (bước tìm khóa trùng và đếm dòng vẫn đọc CSV) |
| "0 dòng bị loại nên quy tắc không cần" | "Quy tắc được chứng minh bằng 9 dòng lỗi tự tạo" |
| "`latest.json` là giao dịch ACID" | "Đổi con trỏ an toàn cho một tiến trình ghi" |

Slide 1 của CP4 ghi "Speedup 12,4% (1,14×)". Nếu bị hỏi, nói rõ 12,4% là tỷ lệ giảm thời gian.

Slide 2 của CP4 ghi dung lượng 471,4 MiB. Đổi từ 493.534.783 bytes thì ra 470,7 MiB, nên khi nói hãy dùng 493,5 MB.

---

## 12. Câu hỏi vấn đáp

### Bài toán và dữ liệu

**1. Đề tài giải quyết việc gì?**
Cho chuyên viên rủi ro biết mỗi ngày loại giao dịch nào gây thiệt hại gian lận lớn nhất, để ưu tiên kiểm tra.

**2. Chưa tới 500 MB thì có phải Big Data không?**
Về dung lượng thì chưa. Nhóm em dùng Spark để thực hành thiết kế phân tán và nói rõ giới hạn này.

**3. Vì sao bỏ chữ "thời gian thực"?**
Vì sản phẩm là xử lý theo lô. Nhóm em sửa tên cho đúng với phần đã làm.

**4. Hệ thống có dự đoán gian lận không?**
Không. Hệ thống dùng nhãn `isFraud` có sẵn. Trong repo có notebook học máy để tham khảo, không thuộc pipeline này.

**5. Vì sao giữ giao dịch 0 đồng?**
Cả 16 dòng đều là gian lận. Xóa đi sẽ làm sai số vụ.

### Kiến trúc

**6. Vì sao dùng Spark, khi nào không cần?**
Với 500 MB, pandas hay DuckDB là đủ và có thể nhanh hơn. Spark có ích khi dữ liệu vượt RAM một máy.

**7. Vì sao cần ba tầng?**
Bronze để luôn tính lại được, Silver để dùng chung dữ liệu sạch, Gold để truy vấn nhanh. Khi sai, biết lỗi ở tầng nào.

**8. Cần cập nhật sau 5 giây thì đổi gì?**
Thêm nguồn sự kiện như Kafka, dùng Structured Streaming có checkpoint, khử trùng theo khóa giao dịch. Giữ lại được schema Silver và các quy tắc.

**9. Tăng 100 lần thì nghẽn ở đâu?**
Trước tiên là shuffle ở bước tìm khóa trùng, sau đó là đọc CSV. Đây là suy luận, nhóm em chưa đo.

### Xử lý và tính đúng

**10. Số dòng trước và sau join có đổi không?**
Không. Bảng danh mục có 5 khóa duy nhất nên mỗi giao dịch khớp tối đa một dòng. CP3 đếm được 6.362.620 ở cả hai phía.

**11. Làm sao biết Gold không đếm trùng?**
Khóa Gold duy nhất, tổng `txn_count` bằng số dòng Silver, và nhóm em tổng hợp trước rồi mới join.

**12. Đối chiếu Gold với dữ liệu gốc thế nào?**
Đọc lại CSV bằng Python thuần, tính 152 nhóm, 4 chỉ số mỗi nhóm, rồi so từng số. Tất cả đều khớp.

**13. Vì sao dùng DECIMAL?**
Số thực có sai số làm tròn. Cộng hơn 6 triệu dòng có thể lệch, còn DECIMAL thì chính xác.

**14. FAILFAST để làm gì?**
Để dữ liệu sai kiểu làm job dừng ngay, không bị đổi thành null mà không ai biết.

**15. Shuffle xảy ra ở đâu?**
Ở bước tìm khóa trùng, chia lại theo ngày và `groupBy` ra Gold. Join dùng broadcast.

### Lưu trữ

**16. Vì sao Parquet?**
Chỉ đọc cột cần, giữ kiểu dữ liệu, nhỏ hơn CSV 53,6%.

**17. Vì sao chia theo ngày?**
Người dùng lọc theo ngày và chỉ có 31 giá trị. Chia theo tài khoản sẽ sinh hàng triệu file nhỏ.

**18. Vì sao không dùng database?**
Gold chỉ 152 dòng và chưa có ứng dụng tra cứu liên tục. Khi cần thì nạp Gold vào database rất dễ.

### Hiệu năng

**19. Đo action nào, có warm-up không?**
CP5 đo cả đọc và `collect`. CP6 đo từ nạp đến công bố, gồm ghi file thật. Mỗi bên bỏ một lần khởi động.

**20. Vì sao hash nhanh hơn mà vẫn đúng?**
Khóa shuffle giảm từ 11 cột còn một số 8 byte. Dòng trùng luôn cùng hash nên không bỏ sót. Nếu có hash lặp thì kiểm lại đủ 11 cột.

**21. Vì sao CP5 nhanh 5,47 lần mà cả pipeline chỉ 1,03?**
Hai phép đo khác phạm vi. CP5 đo một truy vấn. CP6 đo cả quy trình và chỉ bỏ được một lượt phân loại.

**22. Vì sao dùng trung vị?**
Vì một lần chạy chậm bất thường không kéo lệch kết quả như trung bình.

**23. Có suy ra cho cluster được không?**
Không. Đây là số đo trên một máy, bộ nhớ đệm đĩa đã ấm.

### Lỗi và phục hồi

**24. Chạy 3 lần có trùng kết quả không?**
Không. Mỗi lần ghi thư mục mới và chỉ đọc bản mà `latest.json` trỏ tới. Nạp cùng dữ liệu thì bỏ qua.

**25. Đang chạy mà lỗi thì sao?**
Dừng, trả exit 1, ghi log FAILED. Con trỏ không đổi nên người dùng vẫn đọc bản đúng trước đó.

**26. Mất điện thì sao?**
Con trỏ chưa đổi nên bản cũ vẫn dùng được. Chạy lại lệnh, rồi xóa tay thư mục dở dang. Nhóm em chưa thử đúng tình huống mất điện.

**27. Mất worker thì sao?**
Hệ thống chạy một máy nên chưa kiểm được. Trên cluster, Spark tính lại phần bị mất.

**28. Người khác chạy lại được không?**
Được. Nhóm em đã chạy trên máy thứ hai với kết quả trùng. Lần đó phát hiện lỗi I09 và đã sửa.

### Câu hỏi cá nhân

Mỗi người chuẩn bị bốn ý: phần mình làm, một đoạn code để mở, một lỗi đã gặp, nếu làm lại thì đổi gì.

| Người | Mở file nào | Lỗi để kể |
|---|---|---|
| Hương | `duplicate_profile` trong `src/quality_report.py` | Đếm trùng 11 cột gây shuffle và spill lớn |
| Hằng My | `split_silver` trong `src/storage_common.py`, test T02 | Không có mã giao dịch, phải tìm khóa ba cột |
| Dương | `src/ingest_paysim.py`, ca `T06_foreign_manifest` | Manifest trỏ tới dữ liệu máy khác (I09) |
| Dũng | `publish` trong `src/run_pipeline.py`, test T05 | Ghi đè thẳng `latest.json` (I08) |

Chi tiết minh chứng: [dong-gop-ca-nhan.md](dong-gop-ca-nhan.md). File đó ghi Hằng My chưa có commit đứng tên, nên cần chuẩn bị minh chứng riêng trước buổi bảo vệ.

---

## 13. Tra cứu: kiến thức nào nằm ở slide nào

| Slide | Kiến thức | Mục |
|---|---|---|
| **CP4** 1–2 | Baseline, workload, môi trường, trung vị, warm-up | 8.1, 8.2 |
| CP4 3 | Bottleneck, stage, task, shuffle, spill, AQE, Exchange | 6.1, 8.2 |
| CP4 4 | Giả thuyết, một thay đổi, `xxhash64`, biến kiểm soát | 8.1, 8.2 |
| CP4 5 | So trước và sau, speedup, tỷ lệ giảm | 8.1, 8.2 |
| CP4 6 | Kiểm tính đúng, KEEP, giới hạn | 8.2 |
| **CP5** 1 | Bronze, Silver, Gold, Serving, lý do chọn Parquet | 4.1, 7.1, 7.4 |
| CP5 2 | Grain, khóa, DECIMAL, rejects, chỉ số | 6.2 đến 6.7 |
| CP5 3 | Truy vấn nghiệp vụ trên Gold | 7.5 |
| CP5 4 | So CSV và Parquet, `PartitionFilters`, MiB đọc | 7.3, 8.3 |
| CP5 5 | Quality gate, đối soát, `exceptAll`, chạy lại | 9.3 |
| CP5 6 | File nhỏ, cập nhật, Kafka, bước tiếp | 4.2, 7.2 |
| **CP6** 1 | Kiến trúc thật, batch, FAILFAST, `latest.json` | 4 |
| CP6 2 | Chạy end-to-end một lệnh | [File demo](giai-thich-file-demo.md) |
| CP6 3 | T01 đến T06, hai test đầy đủ | 9.2 |
| CP6 4 | Benchmark cả pipeline, giám sát | 8.4, 9.4 |
| CP6 5–6 | READY / CONDITIONAL, P0 đến P2, máy thứ hai | 9.5 |
| **CP7** 1–2 | Đề tài, người dùng, yêu cầu chức năng và phi chức năng | 1, 3.1 |
| CP7 3 | Dataset, 5V, SHA-256, chất lượng | 3, 5 |
| CP7 4 | Kiến trúc, quality gate, đánh đổi | 4 |
| CP7 5 | Nạp, 7 quy tắc, khóa, tổng hợp trước join | 5, 6 |
| CP7 6 | Parquet Snappy, chia theo ngày, SQL | 7 |
| CP7 7 | Ba phép đo, vì sao nhanh, giới hạn | 8 |
| CP7 8 | 8 bài kiểm thử, `--status` | 9 |
| CP7 9 | Kết quả, giới hạn, tăng 100 lần | 10 |
| CP7 10 | Đóng góp từng người | 12 |

**CONDITIONAL** ở slide CP6 nghĩa là đạt có điều kiện: chạy được, không có P0, nhưng lúc đó còn việc P1 về tên đề tài.
