# Giải thích file chạy demo

File chính: [`src/run_pipeline.py`](../src/run_pipeline.py). File truy vấn: [`src/serve.py`](../src/serve.py).
Kiến thức nền (Spark, Parquet, Bronze/Silver/Gold) ở [kien-thuc-van-dap.md](kien-thuc-van-dap.md).

## 1. Ba lệnh demo

```powershell
.\.venv\Scripts\Activate.ps1
python src/run_pipeline.py --config config/pipeline.fixture.json   # 1. chạy cả pipeline với 17 dòng mẫu
python src/serve.py --day 17                                       # 2. hỏi kết quả PaySim thật
python src/run_pipeline.py --status                                # 3. xem lịch sử chạy
```

| Lệnh | Chứng minh điều gì | Dữ liệu |
|---|---|---|
| 1 | Pipeline chạy thật từ nguồn đến công bố | 17 dòng mẫu, chạy trực tiếp |
| 2 | Trả lời được câu hỏi nghiệp vụ | Gold của PaySim **đã build từ trước** |
| 3 | Có giám sát | File `logs/pipeline_runs.jsonl` |

Lệnh 1 mất khoảng 40 đến 47 giây theo hai log gần nhất (28/12 và 01/01). Phần lớn là khởi động Spark và build, không phải do 17 dòng dữ liệu.

Lệnh 2 cần máy đó đã chạy `python src/run_pipeline.py` với PaySim đầy đủ ít nhất một lần.

**Vì sao demo bằng 17 dòng?** PaySim đầy đủ mất một đến hai phút, trong khi cả demo chỉ có 3 phút. Hai lần chạy dùng **cùng một code**, chỉ khác file cấu hình.

---

## 2. Ý tưởng của `run_pipeline.py`

File này là **người điều phối**. Nó không chứa logic tính toán, chỉ gọi các phần đã có theo đúng thứ tự:

```text
config ─► ingest ─► verify_bronze ─► spark_startup ─► build ─► fingerprint ─► serving ─► publish
  │         │             │                             │                       │           │
đọc và    kiểm và      kiểm lại                   Silver, Gold,            chạy 2 truy   đổi con trỏ
kiểm cấu  chép file    SHA-256                    rejects,                 vấn, so với   latest.json
hình      gốc                                     13 kiểm tra              Silver
```

Bước nào lỗi thì dừng tại đó. `publish` nằm **cuối cùng**, nên lỗi ở bất kỳ bước nào trước đó đều không ảnh hưởng người dùng.

| File được gọi | Vai trò |
|---|---|
| `src/ingest_paysim.py` | Nạp dữ liệu (CP2) |
| `src/storage_pipeline.py` (`P`) | Hàm `build` và `check` (CP5) |
| `src/storage_common.py` (`C`) | Spark, schema, quy tắc Silver, công thức Gold |
| `src/quality_report.py` | Hàm `sha256` |
| `sql/*.sql` | Hai câu truy vấn |

---

## 3. Giải thích từng hàm

### `REQUIRED` và `read_config` (dòng 29 và 46)

Đọc file JSON và kiểm đủ 15 khóa **trước khi chạm vào dữ liệu**. Thiếu khóa thì báo lỗi ngay, không đợi chạy nửa chừng mới hỏng.

### `code_sha256` (dòng 34)

Băm toàn bộ `src/*.py` và `sql/*.sql` thành một mã. Nhờ đó biết kết quả được tạo bởi đúng bản code nào. Hàm đổi kiểu xuống dòng Windows về dạng chung để máy nào cũng ra cùng mã.

### `ingest` (dòng 55)

Chạy `ingest_paysim.py` như một tiến trình riêng. Nếu tiến trình đó trả mã khác 0 thì báo lỗi và dừng.

- Lần đầu: `SUCCESS`, chép file vào Bronze.
- Các lần sau: **`SKIPPED_DUPLICATE`**, vì đã có bản cùng SHA-256. Đây là hành vi đúng, không phải lỗi.
- Có cờ `--no-spark` vì bước build sẽ đọc và đếm lại toàn bộ bằng Spark.

### `run` (dòng 99) — hàm quan trọng nhất

1. Tạo `run_id` gồm giờ UTC và 8 ký tự ngẫu nhiên, nên không trùng nhau.
2. Tạo bản ghi `record` với trạng thái ban đầu là **`FAILED`**. Chỉ khi chạy hết mới đổi thành `SUCCESS`. Cách này an toàn: nếu hỏng giữa chừng thì không bao giờ bị ghi nhầm là thành công.
3. Hàm con `timed` chạy từng bước, đo thời gian và nhớ tên bước đang chạy. Khi lỗi thì biết lỗi ở bước nào.
4. `try / except / finally`:
   - `except`: ghi bước lỗi và lý do.
   - `finally`: luôn tắt Spark, kể cả khi lỗi.
5. Ghi một dòng vào `pipeline_runs.jsonl`, dù thành công hay thất bại.

### `verify` (bên trong `run`, khoảng dòng 123)

Hai kiểm tra: manifest có trạng thái `SUCCESS`, và SHA-256 của file Bronze đúng với cấu hình. Băm lại để chắc file không bị sửa sau khi nạp.

### `P.build` (trong `src/storage_pipeline.py`, dòng 33)

Phần làm việc chính:

1. Đọc CSV với schema khai báo trước và FAILFAST.
2. `split_silver`: chuẩn hóa chữ, áp 7 quy tắc, chia thành Silver và rejects. Mỗi dòng vào **đúng một** bảng.
3. Ghi Silver bằng Parquet, chia theo ngày, mỗi ngày một file.
4. Ghi rejects kèm cột `reject_reason`.
5. Xóa cache rồi **đọc lại từ đĩa**, để kiểm đúng thứ đã ghi.
6. `to_gold`: `groupBy` ngày và loại, sau đó mới join tên loại. Ghi Gold.
7. Chạy 13 kiểm tra. Hàm `check` gặp sai là dừng ngay.

Chế độ ghi `errorifexists` nghĩa là thư mục đã có thì báo lỗi, không ghi đè.

### `fingerprint` (dòng 70)

Tạo "dấu vân tay" cho nội dung Silver và Gold, không phụ thuộc thứ tự dòng. Hai lần chạy có cùng dấu vân tay thì nội dung giống nhau. Dùng để so nhanh khi benchmark. So chính xác từng dòng thì dùng `exceptAll` trong test.

### `serve` (dòng 79)

Chạy hai câu SQL trên Gold, rồi chạy cùng câu SQL trên chỉ số tính lại từ Silver. Kết quả phải giống nhau. Bước này cho 4 kiểm tra.

### `publish` (dòng 92)

```python
temp = path.with_name(path.name + '.tmp')
C.save(temp, value)
os.replace(temp, path)
```

Ghi ra file tạm trước, rồi đổi tên đè lên `latest.json`. Người đọc thấy bản cũ hoặc bản mới, không bao giờ thấy file ghi dở. Đây là cách sửa lỗi I08.

### `status` (dòng 173)

Đọc file log và in 10 lần chạy gần nhất: trạng thái, số giây, số dòng vào, số dòng bị loại, lỗi. Cuối bảng có tỷ lệ thành công, thời gian trung vị và bản nào đang phục vụ. Lệnh này không khởi động Spark nên rất nhanh.

### `main` (dòng 192)

Đọc tham số dòng lệnh. Trả **exit 0** khi thành công, **exit 1** khi lỗi, để chương trình khác biết kết quả.

---

## 4. Dữ liệu mẫu 17 dòng

File [`data/fixtures/transactions.csv`](../data/fixtures/transactions.csv), kết quả tính tay ở [`expected.json`](../data/fixtures/expected.json).

**8 dòng được nhận**

| step | Ngày | Loại | Tiền | Gian lận | Dùng để thử |
|---:|---:|---|---:|:---:|---|
| 1 | 1 | PAYMENT | 100,50 | | Dòng bình thường |
| 1 | 1 | TRANSFER | 200,25 | có | Gian lận |
| 2 | 1 | CASH_OUT | 200,25 | có | Gian lận |
| 24 | 1 | ` cash_in ` | 300,00 | | Khoảng trắng và chữ thường được chuẩn hóa; step cuối ngày 1 |
| 24 | 1 | TRANSFER | 0,00 | có | Giữ giao dịch 0 đồng |
| 25 | 2 | DEBIT | 50,10 | | Step đầu ngày 2 |
| 25 | 2 | TRANSFER | 999,90 | | Cùng loại, không gian lận |
| 48 | 2 | TRANSFER | 1.000,10 | có | Gian lận ngày 2 |

**9 dòng bị loại**

| Lỗi trong dữ liệu | Lý do ghi lại | Số dòng |
|---|---|---:|
| Thiếu số tiền; thiếu tài khoản nhận | `null_value` | 2 |
| Tài khoản gửi chỉ có khoảng trắng | `blank_text` | 1 |
| step = 0 | `step_below_1` | 1 |
| Tiền −5,00 | `negative_amount` | 1 |
| isFraud = 2 | `bad_flag` | 1 |
| Loại CRYPTO | `unknown_type` | 1 |
| Hai dòng giống hệt nhau | `duplicate_key` | 2 |

**Gold mong đợi, 6 dòng**

| Ngày | Loại | Số GD | Tổng tiền | Số gian lận | Tiền gian lận |
|---:|---|---:|---:|---:|---:|
| 1 | CASH_IN | 1 | 300,00 | 0 | 0 |
| 1 | CASH_OUT | 1 | 200,25 | 1 | 200,25 |
| 1 | PAYMENT | 1 | 100,50 | 0 | 0 |
| 1 | TRANSFER | 2 | 200,25 | 2 | 200,25 |
| 2 | DEBIT | 1 | 50,10 | 0 | 0 |
| 2 | TRANSFER | 2 | 2.000,00 | 1 | 1.000,10 |

Cộng lại: 8 giao dịch, tổng tiền **2.851,10**, 4 vụ gian lận, tiền gian lận **1.400,60**.

---

## 5. Đọc màn hình khi chạy lệnh 1

```text
##### [<run_id>] config
##### [<run_id>] ingest            → SUCCESS hoặc SKIPPED_DUPLICATE
##### [<run_id>] verify_bronze     → 2 dòng PASS
##### [<run_id>] spark_startup     → chờ lâu ở đây
##### [<run_id>] build             → 13 dòng PASS
##### [<run_id>] fingerprint
##### [<run_id>] serving           → 4 dòng PASS
##### [<run_id>] publish
RUN {"status": "SUCCESS", "rows_in": 17, "rows_accepted": 8, "rows_rejected": 9, "gold_rows": 6, "total_amount": "2851.10", ...}
```

Chỉ vào bốn chỗ: `17 = 8 + 9`, `gold_rows: 6`, `total_amount: 2851.10`, `status: SUCCESS`.

**19 kiểm tra**

| Nhóm | Số | Nội dung |
|---|---:|---|
| Bronze | 2 | Manifest SUCCESS; đúng SHA-256 |
| Build | 13 | Khóa danh mục duy nhất; đúng số dòng; vào = nhận + loại; Silver không null, khóa duy nhất; Gold đúng grain, đủ tên loại, đúng số nhóm; số giao dịch, tổng tiền, số gian lận Gold = Silver; tổng tiền và số gian lận đúng cấu hình |
| Serving | 4 | Hai truy vấn, mỗi truy vấn: có kết quả và khớp Silver |

**Dòng lạ nhưng không phải lỗi**, đều có trong log chạy thành công:

- `The system cannot find the path specified` và `Missing Python executable …`: cảnh báo khi Spark khởi động trên Windows.
- `SUCCESS: The process with PID … has been terminated`: Windows dọn tiến trình Spark lúc kết thúc.

Căn cứ để kết luận là dòng `RUN` và exit code.

---

## 6. Lệnh 2: `serve.py --day 17`

1. Đọc `output/storage/latest.json` để biết bản nào đang phục vụ.
2. Mở Gold của bản đó, 152 dòng. **Không đọc lại 6,36 triệu dòng gốc.**
3. Chạy `sql/risk_by_type.sql` với `:day = 17`.

```sql
SELECT type, type_name_vi, txn_count, total_amount, fraud_count, fraud_amount, fraud_rate_pct
FROM daily_type
WHERE day_index = :day
ORDER BY fraud_amount DESC, txn_count DESC, type
```

- `:day` là tham số, không ghép chuỗi vào SQL.
- Sắp theo tiền gian lận giảm dần. Nếu bằng nhau thì xét số giao dịch rồi tên loại, nên thứ tự luôn cố định.

**Kết quả:** chuyển tiền 320.910.321,62, rút tiền 316.018.128,53, mỗi loại 160 vụ. Ba loại còn lại bằng 0.

**Kết luận để nói:** nên ưu tiên kiểm tra chuyển tiền và rút tiền.

Thêm: `python src/serve.py --top-days` cho 5 ngày thiệt hại nhiều nhất.

Muốn truy vấn dữ liệu mẫu thì phải thêm cấu hình: `python src/serve.py --day 1 --config config/pipeline.fixture.json`.

---

## 7. Hai file cấu hình

| Khóa | `pipeline.fixture.json` | `pipeline.json` |
|---|---|---|
| `source` | 17 dòng mẫu | `data/raw/paysim_data.csv` |
| `storage_root` | `output/fixture/storage` | `output/storage` |
| `expected_rows` | 17 | 6.362.620 |
| `expected_groups` | 6 | 152 |
| `expected_fraud_rows` | 4 | 8.213 |
| `expected_total_amount` | 2851.10 | 1144392944759.77 |
| `serving_day` | 1 | 17 |
| `persist_classified` | true | true |

Nơi lưu khác nhau, nên chạy dữ liệu mẫu **không đụng** kết quả PaySim. Lịch sử chạy thì ghi chung một file, nên `--status` hiện cả hai loại.

---

## 8. Khi có lỗi

| `failed_stage` | Nguyên nhân thường gặp | Cách xử lý |
|---|---|---|
| `config` | JSON hỏng, thiếu khóa, sai đường dẫn | Sửa file cấu hình |
| `ingest` | Thiếu file nguồn, sai SHA-256 | Đặt lại đúng file |
| `spark_startup` | Thiếu Java 17 hoặc winutils | Đặt `JAVA_HOME`, `HADOOP_HOME` |
| `build` | Sai kiểu dữ liệu, có dòng `[FAIL]` | Xem dòng `[FAIL]` hoặc `MALFORMED_RECORD` |

**Demo một lỗi nếu thầy cô yêu cầu:**

```powershell
python src/run_pipeline.py --config config/khong_co.json   # lỗi ở bước config, exit 1
python src/serve.py --day 17                               # kết quả cũ vẫn nguyên
```

Lệnh lỗi sẽ thêm một dòng FAILED vào lịch sử. Đó là hành vi đúng.

**Nếu demo hỏng thật:** đọc thông báo lỗi và bước lỗi, nói rõ sẽ dùng log ghi trước, rồi mở `evidence/checkpoint7/tests/20261228T122035Z/T01_run1.log`. Không giới thiệu log cũ như kết quả chạy trực tiếp.

---

## 9. Lời nói gợi ý khi demo

1. Mở file mẫu: *"Đây là 17 giao dịch nhóm em tự viết, gồm 8 dòng đúng và 9 dòng lỗi. Phần này chạy trực tiếp."*
2. Trong lúc chờ Spark: *"File này gọi lần lượt các bước: nạp, kiểm mã băm, làm sạch, tổng hợp, kiểm tra rồi mới công bố."*
3. Khi xong: *"17 dòng vào, 8 dòng nhận, 9 dòng loại, tổng tiền 2.851,10, đúng bằng số tính tay. Đủ 19 kiểm tra nên kết quả mới được công bố."*
4. Lệnh 2: *"Truy vấn chạy trực tiếp, trên bảng Gold của PaySim đã build từ trước. Ngày 17, chuyển tiền gây thiệt hại lớn nhất."*
5. Lệnh 3: *"Mỗi lần chạy đều được ghi lại, kể cả lần lỗi."*

---

## 10. Câu hỏi về file demo

**Vì sao trạng thái ban đầu là FAILED?**
Để nếu chương trình dừng bất ngờ trong các bước, bản ghi không bị hiểu nhầm là thành công. Chỉ khi xong `publish` mới đổi thành SUCCESS.

**Vì sao `publish` đặt cuối?**
Vì chỉ dữ liệu đã qua mọi kiểm tra mới được đưa ra phục vụ.

**Vì sao không ghi thẳng `latest.json`?**
Nếu hỏng lúc đang ghi, file sẽ dở dang và không đọc được. Ghi file tạm rồi đổi tên thì tránh được.

**Nhiều người chạy cùng lúc thì sao?**
Chưa hỗ trợ. Thiết kế này dành cho một tiến trình ghi. Nhiều người ghi thì cần Delta Lake hoặc Iceberg.

**Kiểm tra "serving khớp Silver" có phải tự so với mình không?**
Một phần, vì cả hai phía dùng chung công thức `to_gold`. Nó bắt được lỗi ghi và đọc Gold. Kiểm tra độc lập thật sự là T03-full, tính lại bằng Python thuần không dùng Spark.

**Vì sao lần chạy thứ hai báo SKIPPED_DUPLICATE?**
Vì file nguồn có cùng SHA-256 với bản đã nạp, nên không chép thêm. Các bước sau vẫn chạy đầy đủ.

**Vì sao phải kiểm SHA-256 hai lần?**
Lần đầu kiểm file nguồn khi nạp. Lần hai kiểm file Bronze sẽ thực sự được đọc.

**Vì sao đặt sẵn số mong đợi trong cấu hình?**
Để phát hiện kết quả lệch. Đổi lại, mỗi bộ dữ liệu mới phải cập nhật SHA-256 và các số này bằng tay (I06).

**`persist_classified` là gì?**
Giữ bảng đã phân loại để ghi rejects mà không phải phân loại lại CSV. Ở mức cả pipeline, nhóm em chưa chứng minh được là nhanh hơn.

**Tối ưu hash của CP4 có trong file này không?**
Không. Phần đó nằm ở `src/pipeline.py`. File demo kiểm trùng theo khóa ba cột trong `split_silver`.

**Chạy thất bại thì thư mục dở dang đi đâu?**
Vẫn nằm trong `storage_root` để tra cứu. Có thể xóa tay mọi bản mà `latest.json` không trỏ tới.

---

## 11. Việc cần làm trước giờ demo

- [ ] Bật `.venv`, chạy thử cả ba lệnh một lần.
- [ ] Kiểm `serve.py --day 17` ra đúng 320.910.321,62.
- [ ] Cắm sạc, đóng ứng dụng nặng.
- [ ] Mở sẵn slide, `data/fixtures/transactions.csv`, `reports/test-results-checkpoint7.csv`.
- [ ] Mở sẵn log dự phòng ở mục 8.
