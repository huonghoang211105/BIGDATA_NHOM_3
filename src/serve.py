"""Demo tầng Serving: chạy truy vấn nghiệp vụ trên bảng Gold mới nhất đã PASS quality gate.

    python src/serve.py --day 17     # rủi ro theo loại giao dịch trong ngày 17
    python src/serve.py --top-days   # 5 ngày có tổng tiền gian lận cao nhất
    python src/serve.py --day 1 --config config/pipeline.fixture.json --json   # fixture CP6, in JSON
"""
import argparse
import json

import storage_common as C


def main():
    """Đọc latest.json, chạy file SQL tương ứng trên Gold và in bảng kết quả."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument('--day', type=int, choices=range(1, 32), metavar='1..31')
    group.add_argument('--top-days', action='store_true')
    parser.add_argument('--config', help='Config của src/run_pipeline.py; bỏ trống = output/storage.')
    parser.add_argument('--json', action='store_true', help='In kết quả dạng JSON để test đọc.')
    args = parser.parse_args()
    pointer = C.ROOT / C.load(C.ROOT / args.config)['storage_root'] / 'latest.json' if args.config else C.LATEST
    if not pointer.is_file():
        raise SystemExit('Chưa có Gold. Chạy trước: python src/run_pipeline.py')
    latest = C.load(pointer)
    spark = C.get_spark('checkpoint5-serve')
    try:
        gold = spark.read.parquet((C.ROOT / latest['dir'] / 'gold').as_posix())
        print(f'Gold: {latest["dir"]}/gold | snapshot {latest["snapshot_sha256"][:12]}')
        result = (C.run_sql(spark, 'top_fraud_days', gold) if args.top_days
                  else C.run_sql(spark, 'risk_by_type', gold, day=args.day))
        if args.json:
            print('JSON ' + json.dumps([r.asDict() for r in result.collect()], ensure_ascii=False, default=str))
        else:
            result.show(truncate=False)
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
