"""Demo tầng Serving: chạy truy vấn nghiệp vụ trên bảng Gold mới nhất đã PASS quality gate.

    python src/serve.py --day 17     # rủi ro theo loại giao dịch trong ngày 17
    python src/serve.py --top-days   # 5 ngày có tổng tiền gian lận cao nhất
"""
import argparse

import storage_common as C


def main():
    """Đọc latest.json, chạy file SQL tương ứng trên Gold và in bảng kết quả."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument('--day', type=int, choices=range(1, 32), metavar='1..31')
    group.add_argument('--top-days', action='store_true')
    args = parser.parse_args()
    if not C.LATEST.is_file():
        raise SystemExit('Chưa có Gold. Chạy trước: python src/storage_pipeline.py')
    latest = C.load(C.LATEST)
    spark = C.get_spark('checkpoint5-serve')
    try:
        gold = spark.read.parquet((C.ROOT / latest['dir'] / 'gold').as_posix())
        print(f'Gold: {latest["dir"]}/gold | snapshot {latest["snapshot_sha256"][:12]}')
        if args.top_days:
            C.run_sql(spark, 'top_fraud_days', gold).show(truncate=False)
        else:
            C.run_sql(spark, 'risk_by_type', gold, day=args.day).show(truncate=False)
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
