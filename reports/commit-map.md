# Bảng đối chiếu mã commit

Ngày 01/01/2027, lịch sử commit được viết lại để bỏ dòng `Co-Authored-By` trong 15 commit. Code, tác giả và ngày giờ không đổi, chỉ mã commit thay đổi.

README và báo cáo dùng mã mới. `evidence/`, `logs/`, `benchmark.csv`, `experiment-log.md` và nhãn trong `src/make_figures.py` vẫn giữ mã cũ vì gắn với kết quả chạy gốc.

| Mã cũ | Mã mới | Commit |
|---|---|---|
| `2b3c258b6e6b` | `0c550c592d5e` | chore(cp2): xoa ket qua chay cu de chay lai |
| `1aa5272cbb36` | `40b8c458f431` | feat(cp2): idempotent ingest, relative paths, run_id-matched logs |
| `fadbcb4afbca` | `d296959f0c68` | checkpoint-2: rerun env, ingestion, raw storage |
| `5f812d2cdb14` | `4187a36ee3d5` | docs(cp2): align report with brief |
| `eee6567533f8` | `69bfe0078a59` | refactor(cp3): read raw via CP2 manifest, relative paths, spark conf evidence |
| `cb853d94d804` | `7f15e4e8209e` | checkpoint-3: rerun pipeline with CP2 lineage |
| `8c80dc116add` | `5bef65fdf3d7` | Merge main into Jake-branch (keep CP2 inspect_raw.py) |
| `ae845921d9ca` | `1c4e2d529e20` | feat(cp4): benchmark tooling - phase timings, Spark event log, stage metrics |
| `f0fe99d59bfc` | `9f52cd5357bc` | docs(cp4): baseline evidence |
| `9bcb71066619` | `1532d76e4af3` | chore(cp4): interleaved benchmark |
| `d2b15a5a8f73` | `cd5105e0a23a` | perf(cp4): hash-prefilter duplicate check |
| `10964fd8acc6` | `994b39c25f88` | docs(cp4): smoke evidence |
| `a3ac9d9767a9` | `e77e38788a42` | docs(cp4): exp1 before/after, correctness gate, report and slides |
| `d77a54b75ee1` | `433f9c7180fa` | docs: chú thích tiếng Việt cho mã nguồn |
| `b3c0dcf08e10` | `4335a53beb42` | docs(cp4): README for benchmark/correctness/tests, smoke after comments |
| `187c75a2907b` | `cc7ca2575e61` | tesst |
| `51e8fc74db57` | `512a0dfa6661` | tesst |
| `4a4e7f28fe2a` | `42d9bbd23d2d` | checkpoint 5 |
| `28bb00e28a51` | `d094374971b5` | checkpoint 6 |
| `7f2db2a4f78a` | `c1a2e592f19c` | checkpoint 6 |
| `aa67755659d1` | `5effb2b91b19` | checkpoint 6 |
| `f4151ed1d31d` | `4ff109ad9768` | checkpoint 6: cap nhat bao cao sau khi chay tren may thu hai |
| `0a7e97bf4d33` | `1e8732b3767f` | checkpoint 7 |
