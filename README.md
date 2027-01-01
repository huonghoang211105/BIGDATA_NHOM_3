# Nhóm 3 — Phát hiện gian lận tài chính trên dữ liệu PaySim

## Đề tài và Thành viên Nhóm 3

- **Đề tài:** Phát hiện gian lận tài chính trên dữ liệu PaySim (Financial Fraud Detection on PaySim).
- **Lưu ý về tên:** tên đăng ký có cụm "theo thời gian thực". Hệ thống đã làm là **xử lý theo lô**, nên bản nộp cuối bỏ cụm này.
- **Thành viên nhóm:**
  1. **Hoàng Thị Diệu Hương** (Nhóm trưởng) — Thu thập evidence, tổng hợp báo cáo slide/markdown, hoàn thiện tài liệu dự án.
  2. **Nguyễn Thị Hằng My** — Quản lý schema, thiết kế các phép biến đổi T1–T4, quy tắc data quality và invariants.
  3. **Nguyễn Hoàng Dương** — Thiết lập môi trường Spark/Hadoop, tối ưu entry point, quản lý snapshot raw và rerun verification.
  4. **Thân Văn Dũng** — Thiết kế bảng Dimension, xử lý phép Join (Many-to-One), xây dựng công thức KPI và đối soát số liệu.

---

## Chạy thử nhanh (không cần tải PaySim)

Cần Python 3.11 hoặc 3.12, Java 17 và winutils (Windows), cài đặt ở mục 10.1.

```powershell
python src/run_pipeline.py --config config/pipeline.fixture.json        # nguồn → Bronze → Silver → Gold → serving
python src/serve.py --day 1 --config config/pipeline.fixture.json       # hỏi kết quả
python tests/test_e2e.py                                                # T01–T06, khoảng 2 phút
```

Hệ thống là **batch**, chưa có streaming. Cài đặt và xử lý lỗi: mục 10. Bản nộp cuối và demo: mục 11.

---

## 1. Cấu trúc Repository

```text
BIGDATA_NHOM_3/
├── README.md                           # Tài liệu tổng thể hướng dẫn đồ án (CP2 → CP7)
├── requirements.txt                    # Thư viện phụ thuộc (pyspark==3.5.9, ghim cứng)
├── .gitignore                          # Cấu hình loại trừ raw lớn, venv, output
│
├── config/
│   ├── config.json                     # Cấu hình pipeline CP3 (input_manifest, SHA-256, số đối soát)
│   ├── pipeline.json                   # [CP6] Config chạy end-to-end trên PaySim
│   ├── pipeline.fixture.json           # [CP6] Config mẫu, chạy với fixture 17 dòng
│   └── dim_transaction_type.csv        # Dimension danh mục loại giao dịch (5 dòng)
│
├── data/
│   ├── fixtures/                       # [CP6] 17 giao dịch giả do nhóm viết + expected.json tính tay
│   ├── sample/                         # [Trong Git] Mẫu nhỏ để chạy thử
│   │   ├── .gitattributes              # *.csv -text: giữ nguyên byte để SHA-256 không đổi
│   │   ├── README.md                   # Nguồn cắt, số dòng, SHA-256 của sample
│   │   └── paysim_sample_1000.csv      # Header + 1.000 dòng đầu của snapshot (74.448 bytes)
│   └── raw/                            # [Ngoài Git, .gitignore] Raw zone
│       ├── .gitkeep
│       ├── paysim_data.csv             # Snapshot nguồn PaySim (493.534.783 bytes, SHA-256 16910f90…4eea6b)
│       └── paysim/                     # Raw bất biến do ingest_paysim.py tạo (CP2)
│           └── ingest_date=2026-11-12/                 # Ngày ingest theo UTC
│               └── run_20261112T175026Z_822219b0/      # run_id = <UTC timestamp>_<8 hex>
│                   ├── paysim_data.csv                 # Bản sao byte-identical của nguồn (input CP3)
│                   ├── manifest.json                   # Manifest của run (đường dẫn tương đối)
│                   └── spark_read_20261112T175026Z_822219b0.json  # Báo cáo Spark đọc raw
│
├── logs/                               # [CP2] Log chạy
│   ├── env_check.txt                   # Output env_check (dòng cuối ENV PASS / ENV FAIL)
│   ├── data_source.json                # Provenance nguồn PaySim do env_check ghi
│   └── ingest_<run_id>.txt             # 1 file log / 1 lần ingest, tên khớp run_id trong manifest
│
├── evidence/
│   ├── checkpoint2/
│   │   └── 20261112T174903Z/           # Output từng lệnh lần chạy lại CP2 (00_commit … 09_history)
│   └── checkpoint3/
│       ├── _runs_20261112T181247Z/     # Output từng lệnh lần chạy lại CP3 (00_commit … 05_latest_and_trees)
│       ├── 20261112T181257Z_65a10a1a/  # Run A — evidence nhẹ tự chép bởi pipeline (--evidence-dir)
│       │   ├── _SUCCESS.json           # Dấu mốc chạy thành công (+ raw_run_id)
│       │   ├── config_used.json        # Snapshot cấu hình đã chạy
│       │   ├── explain_join.txt        # Physical plan của phép join
│       │   ├── explain_summary.txt     # Physical plan của toàn bộ pipeline aggregation
│       │   ├── metrics.json            # Lineage, runtime, quality gates, counts, môi trường, Spark conf
│       │   ├── quality_progress.json   # Tiến độ kiểm tra chất lượng từng chặng
│       │   ├── run.log                 # Mốc [LINEAGE] [INPUT] [CLEAN] [JOIN] [OUTPUT] [BASELINE]
│       │   ├── sample_output.json      # Top 50 dòng kết quả tổng hợp KPI
│       │   ├── sample_transformed.json # Mẫu 5 dòng sau khi hoàn tất T1–T4
│       │   ├── schema_input.txt        # Schema đọc từ raw CSV
│       │   ├── schema_output.txt       # Schema kết quả tổng hợp Parquet
│       │   └── unmatched_sample.json   # Mẫu các dòng unmatched (rỗng = 0 lỗi)
│       └── 20261112T181605Z_058d2196/  # Run B — cùng cấu trúc với run A
│   └── checkpoint4/
│       ├── baseline/<run_id>/          # Mỗi run baseline: run.log, metrics.json, stage/job/phase metrics, explain, env
│       ├── optimized/<run_id>/         # Mỗi run optimized (cùng bộ file); _smoke/, _test_dup_check.txt
│       ├── exp1/                       # summary_exp1.md, correctness.json, compare_runs, console benchmark
│       └── docs_vi/                    # AST check + smoke sau khi thêm chú thích tiếng Việt
│
├── output/                             # [Ngoài Git] Kết quả pipeline CP3
│   ├── latest_success.json             # Con trỏ run SUCCESS mới nhất (run_dir tương đối, raw_run_id)
│   └── snapshot_16910f90577b/<run_id>/ # daily_type_summary/ (Parquet), preview_csv/, file nhẹ như evidence
│
├── metadata/
│   ├── source.json                     # Thông tin data card, nguồn gốc Kaggle PaySim
│   ├── manifest.json                   # Con trỏ tới run SUCCESS mới nhất (bản sao manifest run + run_manifest)
│   └── ingest_history.jsonl            # Lịch sử mọi lần ingest: SUCCESS / SKIPPED_DUPLICATE / FAILED
│
├── reports/
│   ├── checkpoint2.md                  # Báo cáo Checkpoint 2 (brief, exit ticket, nội dung 6 slide)
│   ├── checkpoint3_template.md         # Template báo cáo Checkpoint 3 theo yêu cầu
│   ├── checkpoint3.md                  # Báo cáo kết quả chính thức Checkpoint 3 (Run PASS)
│   ├── checkpoint4.md                  # Báo cáo Checkpoint 4 (mục A–F)
│   ├── figures/                        # Hình CP4: runtime trước/sau, thời gian theo chặng, shuffle/spill
│   ├── BigData_DoAn4_Checkpoint4_Report_Template.pptx  # Template slide của môn
│   ├── BigData_DoAn4_Checkpoint4_Report_Nhom3.pptx     # Slide CP4 đã điền số liệu thật
│   └── build_checkpoint4_pptx.py       # Điền slide từ template, số liệu đọc từ evidence
│
├── src/
│   ├── env_check.py                    # [CP2] Kiểm tra OS/Java/JAVA_HOME/HADOOP_HOME/Python/PySpark + smoke test
│   ├── ingest_paysim.py                # [CP2] Ingest idempotent theo SHA-256, quality gate, manifest, history
│   ├── inspect_raw.py                  # [CP2] Script kiểm tra cấu trúc raw data bằng Spark
│   ├── verify_manifest.py              # [CP2] Xác thực tính toàn vẹn manifest và mã SHA-256
│   ├── quality_report.py               # [CP3] sha256, require, save_json, profile dữ liệu
│   ├── pipeline.py                     # [CP3] Entry point Spark batch pipeline, đọc raw qua metadata/manifest.json
│   ├── compare_runs.py                 # [CP3] So sánh 2 run (exceptAll 2 chiều), exit 0 PASS / 1 FAIL
│   ├── stage_metrics.py                # [CP4] Đọc Spark event log → stage/job/phase metrics + plan AQE cuối
│   ├── benchmark.py                    # [CP4] Chạy pipeline N lần theo git tag (worktree), --pair xen kẽ, ghi benchmark.csv
│   ├── check_correctness.py            # [CP4] Cổng correctness của một session → evidence/checkpoint4/<session>/correctness.json
│   ├── storage_common.py               # [CP5] Quy tắc Silver, công thức Gold, SparkSession dùng chung
│   ├── storage_pipeline.py             # [CP5] Bronze → Silver → Gold → Serving, quality gate, build 2 lần
│   ├── storage_benchmark.py            # [CP5] So CSV / Parquet / Parquet theo ngày
│   ├── serve.py                        # [CP5] Demo truy vấn trên Gold
│   ├── run_checkpoint5.py              # [CP5] Chạy toàn bộ CP5, lưu log
│   ├── run_pipeline.py                 # [CP6] Một lệnh: ingest → build → quality gate → serving → publish; --status
│   ├── pipeline_benchmark.py           # [CP6] Đo end-to-end trước/sau, xen kẽ, ≥ 3 lần mỗi bên
│   └── make_figures.py                 # [CP4] Hình báo cáo (reports/figures/*.png) từ benchmark.csv + stage metrics
│
├── tests/
│   ├── test_dup_check.py               # [CP4] Kiểm trùng mới (hash-prefilter) == cách cũ, kể cả va chạm hash
│   ├── test_storage.py                 # [CP5] Dữ liệu bẩn: 9 dòng lỗi bị loại đúng lý do, KPI tính tay
│   ├── test_e2e.py                     # [CP6] T01–T06 qua lệnh thật, trong sandbox; --full thêm PaySim thật
│   └── check_ast_unchanged.py          # [CP4] Chứng minh commit chỉ đổi comment/docstring (so AST)
│
├── sql/                                # [CP5] Truy vấn serving: risk_by_type.sql, top_fraud_days.sql
├── benchmark.csv                       # [CP4] Mọi run benchmark (session phase1, exp1)
├── experiment-log.md                   # [CP4] Baseline → evidence → hypothesis → change → before/after → decision
│
└── notebooks/
    ├── 01_Checkpoint_Buoi6_Kaggle_v2.ipynb    # Notebook ingestion & environment trên Kaggle
    └── 02_Train_Baseline_PaySim_Kaggle_v2.ipynb # Notebook baseline machine learning tham chiếu
```

---

## 2. Nguồn dữ liệu & Snapshot Contract

- **Bộ dữ liệu:** Synthetic Financial Datasets For Fraud Detection (PaySim).
- **Nguồn gốc:** [Kaggle ealaxi/paysim1](https://www.kaggle.com/datasets/ealaxi/paysim1).
- **Ý nghĩa nghiệp vụ:** Dữ liệu mô phỏng các giao dịch chuyển tiền/thanh toán trên thiết bị di động, được tạo bởi trình mô phỏng PaySim dựa trên dữ liệu tài chính thực tế tại châu Phi.
- **Giấy phép:** CC BY-SA 4.0.
- **Snapshot duy nhất được nhóm chốt và kiểm chứng:**
  - Định dạng: 1 tệp CSV UTF-8 có tiêu đề.
  - Kích thước: **493.534.783 bytes** (~470.67 MB).
  - Số dòng: **6.362.620 dòng**, 11 cột thuộc tính.
  - Mã băm SHA-256: `16910f90577b0d981bf8ff289714510bb89bc71bff7d3f220f024e287e4eea6b`.
  - Grain dữ liệu: Mỗi dòng là một giao dịch mô phỏng tài chính đơn lẻ. Không có thuộc tính `transaction_id` nghiệp vụ gốc duy nhất.

---

## 3. Checkpoint 2 — Environment, Ingestion & Raw Storage

Checkpoint 2 dựng môi trường tái tạo được và raw zone bất biến, có manifest + log truy vết. Lần chạy lại chính thức: code commit `1aa5272`, evidence [`evidence/checkpoint2/20261112T174903Z/`](evidence/checkpoint2/20261112T174903Z/), báo cáo [`reports/checkpoint2.md`](reports/checkpoint2.md).

### 3.1. Môi trường đã kiểm chứng (theo `01_env_check.txt`)

| Thành phần | Version / giá trị thực tế |
|---|---|
| OS | Windows 11 (AMD64) |
| Python | 3.12.10 (bản Microsoft Store, `sys.executable` nằm dưới `WindowsApps\PythonSoftwareFoundation.Python.3.12_…`) |
| Java | Eclipse Temurin OpenJDK 17.0.20.1 (`JAVA_HOME` = `C:\Program Files\Eclipse Adoptium\jdk-17.0.20.101-hotspot\`) |
| PySpark / Spark | 3.5.9 / 3.5.9, master `local[*]` (8 partition mặc định) |
| Hadoop (Windows) | `HADOOP_HOME=D:\hadoop`, có `bin\winutils.exe` |

### 3.2. Setup trên máy khác

```powershell
# 1) Yêu cầu: Python 3.12, JDK 17 (JAVA_HOME), Windows thêm HADOOP_HOME có bin\winutils.exe
python -m venv .venv
.\.venv\Scripts\Activate.ps1          # Linux/macOS: source .venv/bin/activate
python -m pip install -r requirements.txt   # pyspark==3.5.9

# 2) (Windows) đặt biến môi trường cho phiên hiện tại nếu chưa có
$env:JAVA_HOME   = "C:\Program Files\Eclipse Adoptium\jdk-17.0.20.101-hotspot"
$env:HADOOP_HOME = "D:\hadoop"

# 3) Đặt snapshot Kaggle paysim1 vào data/raw/paysim_data.csv
#    (493.534.783 bytes, SHA-256 16910f90577b0d981bf8ff289714510bb89bc71bff7d3f220f024e287e4eea6b)
#    Không có snapshot: dùng data/sample/paysim_sample_1000.csv để chạy thử đọc Spark.
```

### 3.3. Lệnh chạy (tất cả chạy từ gốc repo)

| # | Lệnh | Kỳ vọng |
|---|---|---|
| 1 | `python src/env_check.py` | Dòng cuối `ENV PASS`, exit 0 (sai → `ENV FAIL: <lý do>`, exit 1) |
| 2 | `python src/ingest_paysim.py --source data/raw/paysim_data.csv --dataset paysim --raw-root data/raw` | Lần đầu `SUCCESS`, Spark đọc 6.362.620 dòng |
| 3 | Chạy lại đúng lệnh 2 | `SKIPPED_DUPLICATE`, exit 0, không tạo thư mục raw mới |
| 4 | `python src/ingest_paysim.py --source data/raw/khong_ton_tai.csv --dataset paysim --no-spark` | `FAILED: File nguồn không tồn tại`, exit 1 |
| 5 | `python src/verify_manifest.py --manifest metadata/manifest.json` | `XÁC THỰC MANIFEST: PASS` (bytes + SHA-256 + log tồn tại) |
| 6 | `python src/inspect_raw.py --manifest metadata/manifest.json` | count 6.362.620, schema 11 cột, 5 dòng mẫu |

`--source` và `--raw-root` dạng tương đối được tính từ **gốc repo**. Cờ thêm: `--force` (cố ý tạo run mới dù trùng snapshot), `--no-spark` (bỏ bước Spark), `--spark-master`.

### 3.4. Quy ước thư mục raw

```text
data/raw/<dataset>/ingest_date=YYYY-MM-DD/run_<YYYYMMDDTHHMMSSZ>_<8 hex>/
    <tên file nguồn>            # bản sao byte-identical, không ETL
    manifest.json               # manifest của run
    spark_read_<run_id>.json    # báo cáo Spark (rows, partitions, columns, sample)
```

- **Múi giờ:** `ingest_date` và `run_id` theo **UTC**. Timestamp đầu mỗi dòng log (`2026-11-13 00:50:26,458 [INFO] …`) theo **giờ máy (+07)**. Ví dụ run `20261112T175026Z_822219b0` nằm trong `ingest_date=2026-11-12` dù log ghi 2026-11-13 00:50 giờ Việt Nam.
- Mọi đường dẫn trong manifest / history / log / `spark_read` là **tương đối so với gốc repo** (dạng `data/raw/...`).
- Raw zone không đưa vào Git (`data/raw/*` trong `.gitignore`); chỉ metadata, log, evidence được commit.

### 3.5. Chính sách rerun (idempotent theo SHA-256)

1. Tính SHA-256 nguồn và chạy **quality gate** trước khi copy: file tồn tại, bytes > 0, header đủ 11 cột PaySim, SHA-256 khớp `snapshot_sha256` trong `metadata/source.json`.
2. Nếu `data/raw/<dataset>/` đã có manifest `SUCCESS` cùng SHA-256 (file raw còn và đúng số bytes) → **`SKIPPED_DUPLICATE: trùng snapshot với run <run_id cũ>`**, không copy, exit 0.
3. Ngược lại copy vào `<file>.part` → quality gate lần 2 trên bản sao → đổi tên → Spark đọc kiểm tra → ghi manifest run → cập nhật con trỏ `metadata/manifest.json`.
4. Lỗi ở bất kỳ bước nào → `FAILED`, exit 1, thư mục run dở dang bị xoá (không để lại thư mục raw rỗng).
5. Mọi lần chạy append 1 dòng vào `metadata/ingest_history.jsonl` (`run_id`, `time_utc`, `source`, `sha256`, `bytes`, `status`, `destination`, `log_file`; FAILED có `destination: null` + `planned_destination` + `error`; SKIPPED có `duplicate_of`).
6. Cố ý tạo bản sao mới của cùng snapshot: thêm `--force`.

### 3.6. Vị trí manifest / log / evidence

| Artifact | Vị trí |
|---|---|
| ENV | `logs/env_check.txt`, `logs/data_source.json` |
| SOURCE | `metadata/source.json` (Kaggle paysim1, CC BY-SA 4.0, `snapshot_sha256`) |
| INGEST | `logs/ingest_<run_id>.txt` (1 file / lần chạy), `metadata/ingest_history.jsonl` |
| RAW | `data/raw/paysim/ingest_date=2026-11-12/run_20261112T175026Z_822219b0/` (ngoài Git) |
| TRACE | `metadata/manifest.json` → `run_manifest`, `log_file`, `spark_report` |
| REPO / evidence | `evidence/checkpoint2/20261112T174903Z/` (`00_commit.txt` … `09_ingest_history.txt`), tag `checkpoint-2` |

---

## 4. Checkpoint 3 — Spark Batch Processing Pipeline

Checkpoint 3 xây dựng và kiểm chứng toàn diện một pipeline xử lý dữ liệu theo lô (Batch Processing Pipeline) trên nền tảng Apache Spark. Lần chạy lại chính thức: code commit `eee6567`, run A `20261112T181257Z_65a10a1a`, run B `20261112T181605Z_058d2196`, báo cáo [`reports/checkpoint3.md`](reports/checkpoint3.md), tag `checkpoint-3`.

**Input đọc từ raw zone Checkpoint 2 qua `metadata/manifest.json`** (`config.json` → `"input_manifest"`): pipeline yêu cầu manifest `status = SUCCESS`, lấy `destination` (đường dẫn tương đối theo gốc repo), kiểm SHA-256 file = `manifest.sha256` = `config.expected_sha256`, và ghi lineage `raw_run_id` / `raw_manifest` / `input_path` vào `metrics.json`, `_SUCCESS.json`, `output/latest_success.json`.

### 4.1. Câu hỏi nghiệp vụ giải quyết
> **"Mỗi ngày mô phỏng và mỗi loại giao dịch có bao nhiêu giao dịch, tổng giá trị bao nhiêu, bao nhiêu giao dịch mang nhãn gian lận và tỷ lệ gian lận là bao nhiêu?"**

Output phục vụ báo cáo trực quan phân bố gian lận và làm đầu vào chuẩn cho các mô hình phát hiện bất thường ở các giai đoạn sau.

### 4.2. Kiến trúc luồng xử lý (Data Flow)

```text
metadata/manifest.json (CP2, status SUCCESS) ─▶ raw run 20261112T175026Z_822219b0
    │── data/raw/paysim/ingest_date=2026-11-12/run_20261112T175026Z_822219b0/paysim_data.csv
    │── 493.534.783 bytes, 6.362.620 dòng, SHA-256 khớp manifest và config
    ▼
[Spark Read với Explicit Schema + FAILFAST]
    │── Chặn đứng dữ liệu lỗi định dạng ngay từ tầng đọc
    ▼
[T1: Normalize Strings]
    │── upper(trim(type)), trim(nameOrig), trim(nameDest)
    ▼
[T2: Validate & Quality Gates]
    │── Kiểm null 11 cột, step >= 1, amount >= 0, isFraud IN (0,1), isFlaggedFraud IN (0,1)
    │── Tách invalid vào rejected/ (Đạt: valid = 6.362.620, invalid = 0)
    │── GIỮ NGUYÊN 16 giao dịch amount = 0 vì cả 16 giao dịch này đều là gian lận (isFraud = 1)
    ▼
[T3: Derive Business Features]
    │── day_index = floor((step - 1) / 24) + 1  (Ngày mô phỏng 1..31)
    │── hour_index = (step - 1) % 24            (Giờ trong ngày mô phỏng 0..23)
    │── log_amount = log1p(amount)              (Biến đổi log chuẩn hóa khoảng giá trị)
    ▼
[T4: Explicit Projection]
    │── Chiếu rõ ràng 11 cột gốc + 3 cột phái sinh, giữ nguyên grain 1 dòng = 1 giao dịch
    ▼
[Left Join Dimension]
    │── Join config/dim_transaction_type.csv trên khóa type (Many-to-One)
    │── Kiểm tra Dimension unique (5 types), Broadcast Hash Join loại bỏ shuffle Fact
    │── Đo lường: unmatched = 0, fact rows trước và sau join giữ nguyên 6.362.620 dòng
    ▼
[Aggregation & KPI Calculation]
    │── GroupBy(day_index, type, type_name_vi, flow_group)
    │── Tính: txn_count, total_amount, avg_amount, fraud_count, fraud_amount, fraud_rate_pct
    ▼
[Ghi Output Parquet + Preview CSV]
    │── Ghi Parquet vào thư mục run versioned độc lập với chế độ errorifexists
    │── Ghi CSV preview (Top 50 nhóm có nhiều gian lận nhất)
    ▼
[Readback Verification & Baseline Recording]
    │── Đọc lại Parquet từ đĩa, kiểm tra đối soát totals (tổng dòng, tổng tiền, gian lận, số nhóm)
    │── Ghi nhận _SUCCESS.json, metrics.json, explain physical plan và thời gian thực thi
```

### 4.3. Bảng danh mục loại giao dịch (Dimension Table)

Tệp quản lý nội bộ [`config/dim_transaction_type.csv`](config/dim_transaction_type.csv) bổ sung ngữ nghĩa tiếng Việt và nhóm luồng tài chính:

| type | type_name_vi | flow_group |
|---|---|---|
| CASH_IN | Nạp tiền | CASH_SERVICE |
| CASH_OUT | Rút tiền | CASH_SERVICE |
| DEBIT | Ghi nợ | ACCOUNT_DEBIT |
| PAYMENT | Thanh toán | MERCHANT_PAYMENT |
| TRANSFER | Chuyển tiền | ACCOUNT_TRANSFER |

- **Tính toàn vẹn:** Khóa `type` duy nhất tuyệt đối (0 duplicate keys), không rỗng/null, bao phủ 100% các loại giao dịch trong dữ liệu thực tế.

---

## 5. Hướng dẫn thực thi & Tái tạo (How-to-Run)

### 5.1. Thiết lập môi trường chạy trên Windows

Môi trường yêu cầu (đã kiểm chứng, xem mục 3.1):
- Windows 11, Python 3.12.10 (Microsoft Store).
- Eclipse Temurin OpenJDK 17.0.20.1.
- PySpark/Spark 3.5.9, master `local[*]`.
- Hadoop winutils: `HADOOP_HOME=D:\hadoop` (chứa `bin/winutils.exe` và `bin/hadoop.dll`).

Cài đặt thư viện (venv, xem đầy đủ ở mục 3.2):
```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

### 5.2. Chạy Pipeline bằng một lệnh duy nhất

Điều kiện trước: Checkpoint 2 đã có run SUCCESS (`python src/verify_manifest.py` → PASS).

```powershell
python src/pipeline.py --config config/config.json
# tuỳ chọn: --evidence-dir evidence/checkpoint3   (mặc định; đường dẫn tương đối theo gốc repo)
```

Pipeline sẽ tự động:
1. Đọc `metadata/manifest.json` của CP2, xác thực SHA-256 của file raw (= manifest = config).
2. Khởi động Spark và smoke test cả JVM lẫn Python worker; ghi môi trường + Spark conf thực tế.
3. Đọc dữ liệu, đo lường toàn bộ chất lượng (Quality Profile).
4. Thực thi biến đổi T1–T4, join danh mục và tổng hợp KPI.
5. Ghi kết quả Parquet, đọc lại từ đĩa để đối soát tính toàn vẹn.
6. Cập nhật con trỏ run thành công tại `output/latest_success.json`.
7. Chép file nhẹ (_SUCCESS, config_used, metrics, quality_progress, run.log, explain_*, schema_*, sample_*, unmatched_sample) sang `evidence/checkpoint3/<run_id>/` — không chép Parquet/CSV.

Log khi hoàn thành thành công (run A, mọi đường dẫn tương đối; timestamp log theo giờ máy +07, run_id theo UTC):
```text
[LINEAGE] raw_run_id=20261112T175026Z_822219b0 manifest=metadata/manifest.json input=data/raw/paysim/ingest_date=2026-11-12/run_20261112T175026Z_822219b0/paysim_data.csv
[INPUT] rows=6362620 bytes=493534783
[CLEAN] valid=6362620 rejected=0
[JOIN] before=6362620 after=6362620 unmatched=0
[OUTPUT] groups=152 path=output/snapshot_16910f90577b/20261112T181257Z_65a10a1a/daily_type_summary
[BASELINE] elapsed_sec=175.063
SUCCESS: output/snapshot_16910f90577b/20261112T181257Z_65a10a1a
[EVIDENCE] copied 12 files to evidence/checkpoint3/20261112T181257Z_65a10a1a: ...
```

Các dòng `WARN RowBasedKeyValueBatch: Calling spill()` trong lúc chạy là cảnh báo nội bộ của Spark ở bước profile (groupBy 11 cột để đếm duplicate), không phải lỗi.

### 5.3. Kiểm chứng chạy lại độc lập (Rerun Verification)

Để chứng minh tính xác định (deterministic) và khả năng tái tạo kết quả:
```powershell
# Chạy lần 1 và lưu đường dẫn (run_dir là đường dẫn tương đối theo gốc repo)
python src/pipeline.py --config config/config.json
$cp3First = (Get-Content "output/latest_success.json" -Raw | ConvertFrom-Json).run_dir

# Chạy lần 2
python src/pipeline.py --config config/config.json
$cp3Second = (Get-Content "output/latest_success.json" -Raw | ConvertFrom-Json).run_dir

# So sánh 2 chiều bằng exceptAll trên Spark (nhận đường dẫn tương đối hoặc tuyệt đối)
python src/compare_runs.py $cp3First $cp3Second
```

Kỳ vọng: in run_id hai bên, `Rows: A=152 B=152`, `Rows only in A=0, only in B=0`, **`RERUN PASS: identical schema and business rows in both directions`**, exit 0 (khác nhau → `RERUN FAIL: …`, exit 1).

Kết quả lần chạy lại chính thức (`evidence/checkpoint3/_runs_20261112T181247Z/`):
- `03_compare_A_vs_B.txt`: run A vs run B → RERUN PASS.
- `04_compare_old_vs_A.txt`: run cũ `20261110T095859Z_ec6b3d33` (trước refactor) vs run A → RERUN PASS, tức refactor không đổi kết quả nghiệp vụ. Run cũ đã được xoá sau khi so sánh; evidence nhẹ của nó vẫn xem được qua tag `backup/before-cp3-rerun`.

---

## 6. Kết quả kiểm chứng thực tế (Run PASS Official Evidence)

Dữ liệu được trích xuất từ `metrics.json` của run A `20261112T181257Z_65a10a1a` (run B `20261112T181605Z_058d2196` cho số giống hệt), lưu trong [`evidence/checkpoint3/20261112T181257Z_65a10a1a/`](evidence/checkpoint3/20261112T181257Z_65a10a1a/):

### 6.1. Bảng đối soát số liệu (Invariants Reconciliation)

| Chỉ số kiểm tra | Kỳ vọng đối soát độc lập | Kết quả Spark đo được | Kết luận |
|---|---:|---:|:---:|
| **Tổng số giao dịch (`txn_count`)** | 6.362.620 | **6.362.620** | **PASS** |
| **Tổng số nhãn gian lận (`fraud_count`)** | 8.213 | **8.213** | **PASS** |
| **Tỷ lệ gian lận toàn bộ** | ~0,129082% | **0,129082%** | **PASS** |
| **Tổng giá trị tiền (`total_amount`)** | 1.144.392.944.759,77 | **1.144.392.944.759,77** | **PASS** |
| **Số nhóm `(day_index, type)` quan sát** | 152 | **152** | **PASS** |
| **Tính duy nhất của khóa nhóm output** | Unique (1 dòng/nhóm) | **Unique (100%)** | **PASS** |
| **Số dòng null (trên cả 11 cột gốc)** | 0 | **0** | **PASS** |
| **Số dòng duplicate toàn bộ 11 cột** | 0 | **0** | **PASS** |
| **Số giao dịch 0 đồng (`amount = 0`)** | 16 | **16 (được bảo toàn, cả 16 đều isFraud=1)** | **PASS** |
| **Số dòng bị loại bỏ (`rejected`)** | 0 | **0** | **PASS** |
| **Unmatched rows khi join Dimension** | 0 | **0** | **PASS** |
| **Fact rows trước và sau Join** | 6.362.620 / 6.362.620 | **6.362.620 / 6.362.620** | **PASS** |

### 6.2. Baseline Thời gian & Môi trường thực thi

- **Môi trường chạy:**
  - OS: Windows 11 (AMD64), 8 logical CPUs, RAM **7,8 GiB** (`total_ram_bytes = 8.344.559.616`), ổ chứa output còn trống ~41,9 GB.
  - Python: 3.12.10 (Microsoft Store) | Java: Eclipse Temurin OpenJDK 17.0.20.1 | PySpark/Spark: 3.5.9 (Master: `local[*]`).
  - Hadoop: `HADOOP_HOME=D:\hadoop` (`bin\winutils.exe`, `bin\hadoop.dll`).
  - Spark conf thực tế (`spark.conf.get`): `adaptive.enabled = true`, `shuffle.partitions = 200`, `autoBroadcastJoinThreshold = 10485760b`, `adaptive.coalescePartitions.enabled = true`.
  - Partitions: Input 8 partitions, Output 1 partition (1 file Parquet).
- **Thời gian thực thi (Baseline Runtime, commit `eee6567`):**
  - **Run A:** `20261112T181257Z_65a10a1a` — **175,063 giây** (~2,92 phút).
  - **Run B:** `20261112T181605Z_058d2196` — **171,039 giây** (~2,85 phút).
  - *Phạm vi đo:* Toàn bộ pipeline đầu-cuối (kiểm tra băm, khởi động Spark, đọc schema FAILFAST, profile chất lượng dữ liệu, T1–T4, join, aggregate, ghi Parquet, đọc lại xác thực và xuất preview CSV); không gồm tắt Spark và chép evidence.
  - Chặng chậm nhất: `[LINEAGE]→[INPUT]` (~72 s ở run A, gồm khởi động Spark và profile đếm duplicate 11 cột) — ứng viên tối ưu Buổi 10. Chi tiết từng chặng: `reports/checkpoint3.md` mục F.
- **Phân tích Physical Plan (`explain_summary.txt`):**
  - **Join:** `BroadcastHashJoin LeftOuter BuildRight` kết hợp `BroadcastExchange`. Dimension table (5 dòng) được broadcast trực tiếp sang các worker, loại bỏ hoàn toàn chi phí shuffle cho bảng Fact 6,36 triệu dòng.
  - **Shuffle Exchange:** Duy nhất 1 node `Exchange hashpartitioning(day_index, type, type_name_vi, flow_group, 200)` giữa 2 `HashAggregate` (partial → final) để gom nhóm tính KPI.
  - **AQE:** `AdaptiveSparkPlan` (plan lưu trước khi chạy, `isFinalPlan=false`); lúc chạy AQE gộp 200 shuffle partition của 152 nhóm thành 1 partition nên output chỉ có 1 file Parquet.

---

## 7. Tài liệu và Báo cáo Checkpoint 3

1. **Báo cáo Markdown đầy đủ:** [`reports/checkpoint3.md`](reports/checkpoint3.md) — mục A–G theo `reports/checkpoint3_template.md` và 4 câu Exit Ticket.
2. **Minh chứng nhẹ trong Git:** [`evidence/checkpoint3/20261112T181257Z_65a10a1a/`](evidence/checkpoint3/20261112T181257Z_65a10a1a/) (run A), [`evidence/checkpoint3/20261112T181605Z_058d2196/`](evidence/checkpoint3/20261112T181605Z_058d2196/) (run B), output từng lệnh trong [`evidence/checkpoint3/_runs_20261112T181247Z/`](evidence/checkpoint3/_runs_20261112T181247Z/).
3. **Template Slide 6 trang:** Cập nhật các số liệu chính thức từ Run PASS vào bộ slide thuyết trình của nhóm.

---

## 8. Checkpoint 4 — Benchmark & tối ưu pipeline

### 8.1. Công cụ đo (tag `checkpoint-4-baseline`)

- `src/pipeline.py` ghi thêm mốc `[TIMING] phase=<tên> sec=<giây>` vào `run.log` và `metrics.json → timings_sec`
  (các phase cộng lại = `runtime_sec`): `imports`, `hash` (SHA-256 input + dim), `spark_startup`
  (header check + SparkSession + smoke test + thu thập env), `read_schema`, `profile_null`, `profile_dup`,
  `clean`, `join`, `output`. Mỗi Spark action được gắn job description `<phase> | <action>` để Spark UI và
  event log hiển thị job thuộc chặng nào. Thêm `explain_profile_dup.txt` (plan đếm trùng 11 cột).
  Logic xử lý dữ liệu và mọi bước kiểm chất lượng giữ nguyên.
- Spark event log bật cho mọi run: `spark.eventLog.enabled=true`, `spark.eventLog.dir=logs/spark-events`
  (thư mục ngoài Git; số liệu được xuất sang evidence).
- `src/stage_metrics.py` đọc event log, không cần Spark:

  ```powershell
  python src/stage_metrics.py --event-log logs/spark-events/<spark_app_id> --out-dir <thư mục>
  ```

  Xuất `stage_metrics.csv` (mỗi stage: duration, số task, median/max task time, input, shuffle read/write,
  spill memory/disk, peak execution memory, GC), `job_metrics.csv` (mỗi count()/collect()/write là ≥ 1 job),
  `phase_metrics.csv` (gộp theo phase, kèm số lần quét toàn bộ CSV `fact_scans`) và `sql_final_plans.txt`
  (plan AQE cuối cùng `isFinalPlan=true`). Đơn vị `*_mb` = MiB.
- `src/benchmark.py` chạy pipeline từ **git worktree check-out đúng tag** (`.bench/<commit>`, ngoài Git),
  CSV đầu vào được hard-link (cùng một file vật lý, không copy), mỗi run một dòng trong `benchmark.csv`:

  ```powershell
  # Baseline: 1 run warm-up (ghi lại nhưng loại khỏi median) + 5 run đo
  python src/benchmark.py --label baseline --runs 5 --warmup 1
  # Before/after xen kẽ B, A, B, A, ... mỗi bên một worktree; chạy lại đúng lệnh này = resume
  # (bỏ qua (session, label, run_no) đã có trong benchmark.csv)
  python src/benchmark.py --pair baseline=checkpoint-4-baseline optimized=checkpoint-4-optimized --runs 5 --warmup 1 --session exp1
  # Median / min / max / stdev theo session + nhãn (bỏ warm-up); 2 nhãn → thêm bảng Δ, Δ% so với biên độ baseline
  python src/benchmark.py --summary --session exp1
  ```

  Mỗi run xong ghi ngay 1 dòng vào `benchmark.csv` (cột `session`; các run Phase 1 có `session = phase1`).

  Mỗi run lưu `evidence/checkpoint4/<label>/<run_id>/`: `run.log`, `metrics.json`, `explain_*.txt`,
  `stage_metrics.csv`, `job_metrics.csv`, `phase_metrics.csv`, `sql_final_plans.txt`, `env.json`, `console.txt`.
  Cột `checks` = PASS khi mọi bất biến nghiệp vụ (số dòng, null, trùng, invalid, unmatched, 16 dòng amount = 0,
  fraud 8.213, tổng tiền, 152 nhóm) khớp `config/config.json`.

### 8.2. Experiment 1: kiểm trùng bằng hash-prefilter (tag `checkpoint-4-optimized`)

**Thay đổi duy nhất** (`src/quality_report.py` + chỗ gọi trong `src/pipeline.py`; config Spark không đổi):
đếm dòng trùng toàn bộ 11 cột không còn `groupBy(11 cột)`.

- **Bước 1:** `groupBy(xxhash64(11 cột)).count() > 1` cho ra các hash ứng viên.
- **Nếu rỗng:** 0 trùng. Kết quả chính xác, vì dòng trùng luôn cùng hash.
- **Nếu khác rỗng (bước 2):** broadcast các hash, lọc input, rồi groupBy đủ 11 cột trên tập con.

| Session `exp1` (xen kẽ, 5 run/bên) | Baseline `ae84592` | Optimized `d2b15a5` | Δ |
|---|---:|---:|---:|
| Runtime median (min–max) | 154,751 s (149,459–162,640) | 135,565 s (130,144–138,536) | −19,186 s (−12,4 %), vượt max−min baseline 13,181 s |
| Chặng profile_dup | 38,364 s | 17,366 s | −54,7 % |
| Shuffle write / spill disk (cả run) | 413,8 / 815,2 MiB | 67,6 / 217,0 MiB | −83,7 % / −73,4 % |
| Correctness | | | PASS 283/283, output giống hệt từng ô |

Quyết định: **KEEP**. Chi tiết: [`experiment-log.md`](experiment-log.md), [`reports/checkpoint4.md`](reports/checkpoint4.md).

### 8.3. Kiểm tra correctness, test, hình và slide

```powershell
# Cổng correctness cho một session: row count, profile, business metric, schema, so từng ô + SHA-256 output
# đã sort với run baseline tham chiếu, và chạy tests/test_dup_check.py -> evidence/checkpoint4/<session>/correctness.json
python src/check_correctness.py --session exp1
# So output 2 run bất kỳ (exceptAll 2 chiều); output của run benchmark nằm trong .bench/<commit12>/output/...
python src/compare_runs.py <run_dir_A> <run_dir_B>
# Test kiểm trùng mới == cách cũ (cặp trùng, gần trùng, lặp 3 lần, va chạm xxhash64 thật, chèn dòng trùng vào mẫu)
python tests/test_dup_check.py
# Chứng minh một commit chỉ đổi comment/docstring: AST (bỏ docstring) giống hệt ref
python tests/check_ast_unchanged.py <git-ref> src/pipeline.py src/quality_report.py
# Hình báo cáo (reports/figures/*.png) và slide điền từ template (số liệu đọc từ evidence)
python src/make_figures.py --session exp1
python reports/build_checkpoint4_pptx.py   # cần: pip install python-pptx
```

### 8.4. Tag và commit

| Tag | Commit | Ý nghĩa |
|---|---|---|
| `checkpoint-4-baseline` | `ae84592` | Baseline: tooling đo + logic CP3 (mọi run baseline chạy từ tag này) |
| `checkpoint-4-optimized` | `d2b15a5` | Đúng một thay đổi: kiểm trùng hash-prefilter |
| `checkpoint-4` | commit nộp cuối (nhánh `opt/hash-dedup-check`) | Optimized + evidence + báo cáo + chú thích tiếng Việt; code thực thi giống hệt `checkpoint-4-optimized` (AST check, smoke RERUN PASS: `evidence/checkpoint4/docs_vi/`) |

Hai tag `checkpoint-4-baseline` / `checkpoint-4-optimized` không bao giờ bị di chuyển. Muốn chạy lại before/after:
`python src/benchmark.py --pair baseline=checkpoint-4-baseline optimized=checkpoint-4-optimized --runs 5 --warmup 1 --session <tên mới>`.

**Lưu ý Windows:** repo bật `core.autocrlf=true` nên worktree `.bench/` check-out `config/dim_transaction_type.csv`
dạng CRLF (SHA `9f570105…`), khác bản LF ở checkout chính (`e3061072…`). Hai phía benchmark nhận cùng byte;
output không đổi (`evidence/checkpoint4/optimized/_smoke/dim_crlf_data_check.txt`).

**Xem lại Spark UI sau khi run kết thúc** (để chụp ảnh stage): mở Spark History Server trên thư mục event log:

```powershell
$env:SPARK_HOME = (python -c "import pyspark,os;print(os.path.dirname(pyspark.__file__))")
$env:SPARK_HISTORY_OPTS = "-Dspark.history.fs.logDirectory=file:///D:/BIGDATA_NHOM_3/logs/spark-events"
& "$env:SPARK_HOME\bin\spark-class.cmd" org.apache.spark.deploy.history.HistoryServer   # rồi mở http://localhost:18080
```

---

## 9. Checkpoint 5 — Storage & Serving

Bronze (CSV gốc) → Silver (Parquet sạch, chia theo `day_index`) → Gold (`daily_type`, 152 dòng) → Serving (Spark SQL).
Báo cáo: [`reports/checkpoint5.md`](reports/checkpoint5.md). Slide: `reports/BigData_DoAn5_Checkpoint5_Report_Nhom3.pptx`.
Evidence: [`evidence/checkpoint5/`](evidence/checkpoint5/).

### 9.1. Chạy

Cần Java 17, winutils (Windows) và file `data/raw/paysim_data.csv` như mục 3.2. Python 3.11 và 3.12 đều chạy được.
Đã chạy với Temurin 17.0.21.1 và winutils Hadoop 3.3.6. Các script CP5 tự tìm `D:\hadoop` và
`D:\bigdata_tools\jdk-17*`; script CP2–CP4 (kể cả ingest) thì cần đặt `JAVA_HOME`, `HADOOP_HOME` trước.

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt

$env:JAVA_HOME   = (Get-Item "D:\bigdata_tools\jdk-17*").FullName   # sửa theo máy bạn
$env:HADOOP_HOME = "D:\hadoop"
$env:PATH        = "$env:JAVA_HOME\bin;$env:HADOOP_HOME\bin;$env:PATH"

python src/ingest_paysim.py --source data/raw/paysim_data.csv   # Bronze, chỉ cần một lần trên mỗi máy
python src/run_checkpoint5.py                                   # toàn bộ CP5, lưu log vào evidence/checkpoint5/_logs/
```

Từng phần và demo:

```powershell
python tests/test_storage.py        # quy tắc loại dòng lỗi
python src/storage_pipeline.py      # build Silver + Gold hai lần, quality gate, serving
python src/storage_benchmark.py     # CSV và Parquet, 9 vòng đo
python src/serve.py --day 17        # DEMO: rủi ro theo loại giao dịch trong một ngày
python src/serve.py --top-days      # DEMO: 5 ngày thiệt hại nhiều nhất
python reports/build_checkpoint5_pptx.py   # dựng lại slide từ evidence, cần python-pptx
```

Mỗi lần build ghi vào `output/storage/<build_id>/` mới, khoảng 255 MB một bản. `latest.json` trỏ tới bản PASS mới nhất.
Có thể xóa tay các bản cũ mà `latest.json` không trỏ tới.

### 9.2. Kết quả chính

| | CSV | Parquet phẳng | Parquet theo ngày |
|---|---:|---:|---:|
| Dung lượng | 548,9 MB | 275,6 MB | **254,7 MB** (−53,6%) |
| Truy vấn 1 ngày, median | 1,35 s | 0,25 s | 0,25 s |
| Truy vấn 31 ngày, median | 6,24 s | 2,43 s | 1,79 s |
| MiB đọc cho 1 ngày | 528,4 | 12,8 | **2,7** |

Kiểm tra: 38/38 PASS, hai lần build giống hệt. Giới hạn của phép đo: xem báo cáo mục D.

**Lưu ý lineage:** CP5 ingest lại cùng snapshot trên máy khác, nên `metadata/manifest.json` nay trỏ tới raw run
`20261216T155609Z_e5844d19`. Số liệu CP3 và CP4 ở các mục trên thuộc raw run `20261112T175026Z_822219b0`. Hai bản cùng SHA-256.

---

## 10. Checkpoint 6 — Tích hợp và kiểm thử

Báo cáo: [`reports/checkpoint6.md`](reports/checkpoint6.md). Slide: `reports/BigData_DoAn6_Checkpoint6_Report_Nhom3.pptx`.
Test: [`reports/test-results.csv`](reports/test-results.csv). Benchmark: [`reports/benchmark-checkpoint6.csv`](reports/benchmark-checkpoint6.csv).
Lỗi và rủi ro: [`reports/issue-log.md`](reports/issue-log.md). Evidence: [`evidence/checkpoint6/`](evidence/checkpoint6/).

### 10.1. Cài đặt

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

Trên Windows, đặt winutils ở `D:\hadoop\bin`. Nếu máy chưa có Java, đặt JDK 17 ở `D:\bigdata_tools\jdk-17*`.
Script tự tìm hai chỗ này. Nếu để ở nơi khác, đặt biến môi trường trong cửa sổ PowerShell trước khi chạy:

```powershell
$env:JAVA_HOME   = "C:\duong-dan\jdk-17"      # thư mục có bin\java.exe
$env:HADOOP_HOME = "C:\duong-dan\hadoop"      # thư mục có bin\winutils.exe và bin\hadoop.dll
$env:PATH        = "$env:JAVA_HOME\bin;$env:HADOOP_HOME\bin;$env:PATH"
```

`python tests/test_e2e.py` kiểm môi trường trước. Thiếu thứ gì thì in ra thứ đó kèm cách sửa, exit 2.

### 10.2. Chạy

```powershell
# PaySim thật: đặt file Kaggle vào data/raw/paysim_data.csv trước (mục 2)
python src/run_pipeline.py
python src/serve.py --day 17
python src/serve.py --top-days
python src/run_pipeline.py --status          # lịch sử chạy, runtime, lần công bố gần nhất

python tests/test_e2e.py                     # T01–T06, fixture trong sandbox
python tests/test_e2e.py --full              # thêm PaySim thật, ghi reports/test-results-checkpoint7.csv
python src/pipeline_benchmark.py --runs 5    # khoảng 10 phút
python reports/build_checkpoint6_pptx.py     # dựng lại slide, cần python-pptx
```

Exit code 0 là thành công, 1 là lỗi. Output: `output/storage/<run_id>/{silver,gold,rejects}`; `output/storage/latest.json` trỏ bản đang phục vụ.

### 10.3. Khi có lỗi

| Dấu hiệu | Cách xử lý |
|---|---|
| `failed_stage: config` | Sửa file config: JSON hỏng hoặc thiếu khóa |
| `failed_stage: ingest` | Đặt lại đúng file nguồn. SHA-256 phải khớp `metadata/source.json` |
| `failed_stage: build` | Xem kiểm tra `[FAIL]` hoặc dòng `MALFORMED_RECORD` trong log |

Sửa xong thì chạy lại đúng lệnh cũ. Run lỗi không đổi `latest.json`, nên `serve.py` vẫn trả kết quả đúng trước đó.
Thư mục build của run lỗi còn lại trong `output/storage/` để tra cứu; có thể xóa tay mọi bản mà `latest.json` không trỏ tới.

### 10.4. Đối chiếu code với evidence

Mỗi run ghi `code_sha256`, băm từ `src/*.py` và `sql/*.sql`. Tính lại trên commit đang có rồi so với `evidence/checkpoint7/runs/*/run.json` (hoặc `checkpoint6`, code hai bản giống nhau):

```powershell
python -c "import sys; sys.path.insert(0, 'src'); import run_pipeline; print(run_pipeline.code_sha256())"
```

### 10.5. Giới hạn

- Chạy local một máy, một tiến trình ghi tại một thời điểm.
- Mỗi snapshot mới phải cập nhật SHA-256 và các số đối soát trong config.
- Thống kê gian lận đã gắn nhãn, chưa dự đoán và chưa xử lý theo thời gian thực.

---

## 11. Checkpoint 7 — Bản nộp cuối và bảo vệ

`src/` và `sql/` giữ nguyên từ Checkpoint 6 (`code_sha256` = `1b2a662152ba…`). Checkpoint 7 chạy lại test và benchmark trên đúng bản này.

| Sản phẩm | Vị trí |
|---|---|
| Báo cáo tổng kết | `reports/BigData_DoAn7_Bao_Cao_Tong_Ket_Nhom3.docx` |
| Slide bảo vệ, 10 trang | `reports/BigData_DoAn7_Final_Report_Nhom3.pptx` |
| Đóng góp cá nhân | [`reports/dong-gop-ca-nhan.md`](reports/dong-gop-ca-nhan.md) |
| Kịch bản bảo vệ, demo, hỏi đáp | [`reports/kich-ban-checkpoint7.md`](reports/kich-ban-checkpoint7.md) |
| Kết quả test | [`reports/test-results-checkpoint7.csv`](reports/test-results-checkpoint7.csv), log ở [`evidence/checkpoint7/`](evidence/checkpoint7/) |
| Lỗi và rủi ro còn lại | [`reports/issue-log.md`](reports/issue-log.md) |

### 11.1. Demo 3 phút

```powershell
python src/run_pipeline.py --config config/pipeline.fixture.json   # 17 dòng mẫu, chạy trực tiếp từ đầu đến cuối
python src/serve.py --day 17                                       # truy vấn trên Gold PaySim đã build trước
python src/run_pipeline.py --status                                # lịch sử chạy
```

Lệnh thứ hai cần đã chạy `python src/run_pipeline.py` ít nhất một lần trên máy đó.

### 11.2. Chạy test theo từng phần

`--full` gồm hai phần độc lập. Có thể tách ra; cùng tên phiên thì kết quả gộp vào một bảng:

```powershell
python tests/test_e2e.py --part fixture --session thu1   # T01–T06, không cần PaySim
python tests/test_e2e.py --part paysim  --session thu1   # T03-full, T04-full
```

Phần `paysim` cấp cho Spark tới 4 GB. Máy còn ít RAM trống thì chạy lần lượt.

### 11.3. Dựng lại slide và báo cáo

```powershell
python -m pip install python-pptx python-docx matplotlib
python reports/build_checkpoint7_figures.py
python reports/build_checkpoint7_pptx.py
python reports/build_checkpoint7_docx.py
```

Số đo được đọc từ evidence. Họ tên và MSSV nằm ở `reports/thanh_vien.json`.
