# Checkpoint 6 — Tích hợp, kiểm thử và nghiệm thu thử (Nhóm 3)

| Thông tin | Kết quả |
|---|---|
| Nhóm / thành viên | Nhóm 3: Hoàng Thị Diệu Hương, Nguyễn Thị Hằng My, Nguyễn Hoàng Dương, Thân Văn Dũng |
| Đề tài | Phát hiện gian lận tài chính trên PaySim |
| Commit | Commit mới nhất của nhánh `main`. Test và hai run ở mục B có `code_sha256` = `1b2a662152ba…`; đối chiếu bằng lệnh ở README mục 10.4 |
| Snapshot | SHA-256 `16910f90…4eea6b`, 493.534.783 bytes, 6.362.620 dòng |
| Test | **8/8 PASS**: [test-results.csv](test-results.csv) |
| Trạng thái | **CONDITIONAL**, điều kiện ở mục E |

## A. Kiến trúc

```mermaid
flowchart LR
  S["Nguồn<br/>paysim_data.csv"] -->|"SHA-256, 11 cột"| I["Ingest<br/>ingest_paysim.py<br/>Bronze + manifest"]
  I -->|"schema cứng, FAILFAST"| P["Process<br/>Spark: 7 quy tắc chất lượng"]
  P --> V["Silver<br/>Parquet theo day_index"]
  P --> R["Rejects<br/>kèm lý do"]
  V -->|"groupBy ngày, loại"| G["Gold daily_type<br/>152 dòng"]
  G --> Q{"Quality gate<br/>+ đối chiếu serving"}
  Q -->|"mọi kiểm tra PASS"| L["latest.json"]
  Q -->|"lỗi: exit 1"| X["Giữ bản cũ,<br/>ghi log FAILED"]
  L --> U["Serving<br/>serve.py + sql/*.sql"]
```

Mọi ô đều là code đã chạy. [`src/run_pipeline.py`](../src/run_pipeline.py) gọi lần lượt các bước, đọc [`config/pipeline.json`](../config/pipeline.json).

| Hợp đồng | Nội dung |
|---|---|
| Grain | Silver: 1 dòng = 1 giao dịch. Gold: 1 dòng = 1 ngày mô phỏng × 1 loại giao dịch |
| Khóa | Silver: `(step, nameOrig, nameDest)`. Gold: `(day_index, type)` |
| Dòng vi phạm quy tắc | Vào `rejects` kèm lý do, job chạy tiếp |
| Sai kiểu dữ liệu, sai SHA-256, lệch tổng | Job dừng, exit 1, không công bố |
| Cập nhật | Mỗi lần chạy ghi thư mục mới, rồi đổi `latest.json` |

**Chọn batch, không dùng Kafka.** Câu hỏi nghiệp vụ là thống kê theo ngày, dữ liệu là một file tĩnh, nên chạy lại cả snapshot trong một đến hai phút là đủ.

- *Được:* dễ tái lập, chạy lại cho kết quả giống hệt, không phải vận hành broker và checkpoint.
- *Mất:* không phát hiện được giao dịch ngay khi phát sinh. Kafka từng nằm trong kế hoạch cuối CP5 nhưng **chưa triển khai**.

**Giới hạn:** chạy local một máy; một tiến trình ghi tại một thời điểm; thống kê gian lận đã gắn nhãn `isFraud`, chưa dự đoán giao dịch mới.

## B. End-to-end

```powershell
python src/run_pipeline.py            # ingest → Silver → Gold → quality gate → serving → publish
python src/serve.py --day 17          # truy vấn nghiệp vụ
```

| Mục | Kết quả |
|---|---|
| Run ID | `20261218T024117Z_447290b7`, chạy lại `20261218T024205Z_904ab2e0` |
| Input | 6.362.620 dòng; nhận 6.362.620, loại 0 |
| Gold | 152 dòng; tổng tiền 1.144.392.944.759,77; 8.213 gian lận; tiền gian lận 12.056.415.427,84 |
| Evidence | [run.json, quality.json, serving](../evidence/checkpoint6/runs/20261218T024117Z_447290b7/) |

**Câu hỏi: trong ngày 17, loại giao dịch nào gây thiệt hại gian lận lớn nhất?** Chuyển tiền, 320.910.321,62 (160 vụ). Rút tiền gần bằng: 316.018.128,53 (160 vụ). Ba loại còn lại không có gian lận.

## C. Tests

Lệnh: `python tests/test_e2e.py --full`. Test gọi đúng các lệnh ở mục B. T01–T06 chạy trong sandbox với [fixture 17 dòng](../data/fixtures/transactions.csv) do nhóm tự viết, kết quả kỳ vọng [tính tay](../data/fixtures/expected.json). Log: [`evidence/checkpoint6/tests/20261218T023916Z/`](../evidence/checkpoint6/tests/20261218T023916Z/).

| ID | Kỳ vọng | Thực đo | Kết quả |
|---|---|---|---|
| T01 Happy path | Gold 6 dòng × 8 cột và 2 truy vấn bằng kết quả tính tay | Khớp; tổng tiền 2.851,10 | PASS |
| T02 Quality | 9 dòng lỗi bị loại đúng 7 lý do; sai kiểu thì job dừng | 9/9 đúng lý do; sai kiểu: exit 1 ở bước build | PASS |
| T03 Reconciliation | 17 = 8 + 9; tiền Silver = Gold; tiền gian lận serving = 1.400,60 | 17 = 8 + 9; 2.851,10 = 2.851,10; 1.400,60 | PASS |
| T04 Rerun | Không tạo thêm raw; ba bảng giống hệt lần 1 | `SKIPPED_DUPLICATE`, 1 bản raw; `exceptAll` hai chiều = 0 dòng | PASS |
| T05 Fault | Lỗi rõ, không công bố output sai | 4/4 lỗi: exit 1, log nêu bước và lý do; bản đang phục vụ không đổi byte nào | PASS |
| T06 Recovery | Khôi phục, chạy lại, giống T01 | Exit 0; ba bảng và truy vấn serving giống T01. Manifest trỏ tới raw của máy khác: tự trỏ lại, exit 0 | PASS |
| T03-full | PaySim thật: 152 nhóm × 4 KPI bằng bản tính lại từ CSV không dùng Spark | 0/152 nhóm lệch; so với CP3: 50 nhóm, 0 ô khác | PASS |
| T04-full | PaySim thật: hai lần chạy giống hệt | Silver, Gold, rejects giống hệt | PASS |

Bốn lỗi của T05: thiếu input, config hỏng, input bị sửa một số tiền, và tổng tiền lệch. Lỗi cuối xảy ra **sau khi** Silver và Gold đã ghi xong, nên chứng minh được bản dở dang không lọt ra serving.

Tiền dùng `DECIMAL(20,2)` nên so bằng tuyệt đối, không cần tolerance. Không có test FAIL hay BLOCKED. Nhóm không có streaming nên không áp dụng test replay và late event.

## D. Benchmark và monitoring

**Thay đổi duy nhất:** bản cũ đọc và phân loại CSV hai lần, một lần để ghi Silver và một lần để ghi rejects. Bản mới persist bảng đã phân loại (`persist_classified`) nên chỉ làm một lần.

**Giao thức:** toàn bộ PaySim, cùng máy (Spark 3.5.9 `local[*]`, 16 CPU logic, driver 4g). Mỗi lần đo là một tiến trình mới, tính từ ingest đến publish, gồm mọi quality gate. Một warm-up mỗi bên bị loại, rồi 5 vòng đảo thứ tự. OS cache ấm. Raw đã có sẵn nên ingest chỉ kiểm SHA-256, không copy.

| Vòng | Baseline (s) | Optimized (s) | Chênh (s) |
|---|---:|---:|---:|
| 1 | 46,715 | 45,697 | 1,018 |
| 2 | 47,170 | 45,363 | 1,807 |
| 3 | 49,495 | 45,868 | 3,627 |
| 4 | 46,049 | 42,085 | 3,964 |
| 5 | 44,571 | 41,047 | 3,524 |
| **Median** | **46,715** | **45,363** | |

- **Speedup cả pipeline: 1,03×.** Riêng bước build: 38,609 → 36,243 s, 1,07×.
- **Correctness:** 12/12 lần chạy cho cùng dấu vân tay nội dung Silver và Gold, cùng số dòng và tổng tiền.
- **Mức lợi nhỏ.** Bản mới nhanh hơn ở cả 5 vòng, nhưng khoảng min–max của hai bên chồng nhau (44,6–49,5 và 41,0–45,9).
- **Quyết định: KEEP**, vì kết quả không đổi và chỉ thêm vài dòng code. Không coi đây là cải thiện lớn.

Benchmark chạy trước khi sửa I09 (`code_sha256` = `37976b4d7dee…`). Bản sửa chỉ đụng cách cập nhật manifest khi ingest gặp bản trùng, không đụng phần xử lý dữ liệu.

Từng lần đo: [benchmark-checkpoint6.csv](benchmark-checkpoint6.csv), [summary.json](../evidence/checkpoint6/bench_20261218T010146Z/summary.json).

Hai kết quả đã có từ trước, đo ở phạm vi khác nên không cộng dồn với số trên:

| Checkpoint | Phạm vi | Kết quả |
|---|---|---|
| CP4 | Pipeline CP3, kiểm trùng bằng hash, máy khác (8 CPU) | 154,751 → 135,565 s (1,14×) |
| CP5 | Truy vấn 1 ngày, CSV → Parquet theo ngày | 1,3465 → 0,2461 s (5,47×) |

**Monitoring.** Mỗi lần chạy, kể cả lỗi, ghi một dòng vào `pipeline_runs.jsonl`: run ID, thời gian, config, `code_sha256`, snapshot, số dòng nhận và loại, thời gian từng bước, trạng thái, bước lỗi và lý do. Lệnh xem nhanh: `python src/run_pipeline.py --status`.

- Log thật: [`logs/pipeline_runs.jsonl`](../logs/pipeline_runs.jsonl) (PaySim), [log của test](../evidence/checkpoint6/tests/20261218T023916Z/pipeline_runs.jsonl) (có cả run FAILED).
- Freshness: `--status` in thời gian từ lần công bố gần nhất. PaySim là file tĩnh nên con số này đo độ mới của lần chạy, không phải của giao dịch.
- **Bất thường quan sát được:** hai lần chạy sau benchmark mất 64,9 và 94,7 s, lần chạy lại mất 47,0 và 62,6 s, so với 41–50 s khi benchmark. Cùng code và dữ liệu, kết quả vẫn đúng, chưa rõ nguyên nhân (I04). Vì vậy chỉ so các lần đo xen kẽ trong cùng một phiên.

## E. Readiness

**CONDITIONAL.** Pipeline chạy thông, test đạt, không có P0. Chuyển READY khi xong việc P1 cuối cùng là I03:

| Issue | Việc | Test xác nhận |
|---|---|---|
| I01, xong | Commit code CP6 | `code_sha256` tính lại trùng với evidence |
| I02, xong | Chạy trên máy thứ hai (Python 3.12.10, Java 17.0.12) | Fixture [6/6 PASS](../evidence/checkpoint6/tests/may_thu_hai_20261218T021916Z.txt); [PaySim đầy đủ](../evidence/checkpoint6/tests/may_thu_hai_paysim_day_du.txt) SUCCESS, 67,6 s, 5 ngày thiệt hại nhiều nhất trùng từng số |
| I09, xong | Sửa lỗi lộ ra khi chạy trên máy thứ hai: `manifest.json` trong Git trỏ tới raw của máy khác | Ca mới trong T06 PASS trên cả hai máy; máy thứ hai chạy lại bản đã sửa: [6/6 PASS](../evidence/checkpoint6/tests/may_thu_hai_20261218T025434Z.txt) |
| I03, còn mở | Thống nhất với giảng viên cách gọi "thời gian thực" vì hệ thống là batch | Tên đề tài khớp kiến trúc |

Đầy đủ: [issue-log.md](issue-log.md). Hướng dẫn chạy: [README mục 10](../README.md). Dữ liệu mẫu: fixture do nhóm tự viết; PaySim theo giấy phép CC BY-SA 4.0.

## F. Kế hoạch P7

Phân công là đề xuất theo vai trò trong README, nhóm xác nhận và điền ngày.

| Việc | Người | Hạn | Test xác nhận |
|---|---|---|---|
| Hỏi giảng viên về cách gọi "thời gian thực" | Hương | Trước B15 | I03 |
| Chạy thử trọn kịch bản demo trên máy thứ hai, làm máy dự phòng | Dương | Trước B15 | Cả 3 lệnh demo exit 0 |
| Chạy lại `test_e2e.py --full` trên commit cuối | Dũng | Trước B15 | 8/8 PASS |
| Rà quy tắc chất lượng, chuẩn bị trả lời về khóa và rejects | Hằng My | Trước B15 | T02, T03 |

**Kịch bản demo (khoảng 4 phút)**

1. `python src/run_pipeline.py --config config/pipeline.fixture.json`: chạy từ đầu đến cuối, 20–30 giây.
2. `python src/serve.py --day 17`: trả lời câu hỏi nghiệp vụ trên PaySim thật.
3. `python src/run_pipeline.py --status`: xem lịch sử chạy.
4. Mở `test-results.csv`, giải thích T05.

**Dự phòng:** nếu Spark không khởi động được, mở log trong `evidence/checkpoint6/tests/` và nói rõ đó là log ghi sẵn, không phải kết quả live.

## Exit ticket

- **Đã chứng minh:** run lỗi không làm hỏng kết quả đang phục vụ, kể cả khi lỗi xảy ra sau lúc ghi Gold (T05).
- **Rủi ro còn lại:** tên đề tài ghi "thời gian thực" nhưng hệ thống là batch (I03).
- **Việc tiếp theo:** thống nhất cách gọi với giảng viên (Hương, trước B15).
