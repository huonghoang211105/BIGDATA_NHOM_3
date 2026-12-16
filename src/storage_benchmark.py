"""Checkpoint 5: so CSV, Parquet phẳng và Parquet partition theo ngày trên cùng dữ liệu Silver.

    python src/storage_benchmark.py [--rounds 9]

Giao thức: cùng Silver, cùng schema khai báo, cùng truy vấn, cùng SparkSession, không cache. Mỗi cặp
(truy vấn, định dạng) có 1 lần warm-up bị loại, sau đó đo theo vòng và xoay thứ tự định dạng. Thời gian gồm
cả đọc lẫn collect(). Mọi lần chạy đều phải trả đúng kết quả mong đợi. OS cache không được xóa.
"""
import argparse
from contextlib import redirect_stdout
import csv
from datetime import datetime, timezone
from statistics import median
from time import perf_counter

import stage_metrics
import storage_common as C

FORMATS = ['csv', 'parquet', 'parquet_by_day']
DAY = 17


def kpi(df, *keys):
    """KPI đếm giao dịch, tổng tiền, số gian lận theo khóa."""
    from pyspark.sql import functions as F
    return (df.groupBy(*keys).agg(F.count('*').alias('txn_count'), F.sum('amount').alias('total_amount'),
                                  F.sum('isFraud').alias('fraud_count')).orderBy(*keys))


QUERIES = {'one_day': lambda df: kpi(df.filter(f'day_index = {DAY}'), 'type'),
           'all_days': lambda df: kpi(df, 'day_index', 'type')}


def main():
    """Ghi hai bản phẳng, kiểm cùng dữ liệu, warm-up, đo, rồi ghi log từng lần chạy và bảng tổng hợp."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--rounds', type=int, default=9,
                        help='Bội số của 3 để mỗi định dạng đứng mỗi vị trí số lần bằng nhau.')
    args = parser.parse_args()
    if args.rounds < 3:
        parser.error('Đề yêu cầu ít nhất 3 lần đo mỗi định dạng')
    latest = C.load(C.LATEST)
    bench_id = 'bench_' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    out, evidence = C.STORAGE / bench_id, C.EVIDENCE / bench_id
    evidence.mkdir(parents=True)
    spark = C.get_spark('checkpoint5-benchmark', event_log=True)
    app_id = spark.sparkContext.applicationId
    label = spark.sparkContext.setJobDescription
    try:
        silver_path = C.ROOT / latest['dir'] / 'silver'
        silver = spark.read.parquet(silver_path.as_posix())
        schema = silver.schema
        paths = {'csv': out / 'csv', 'parquet': out / 'parquet', 'parquet_by_day': silver_path}
        label('prepare')
        # Hai bản phẳng: cùng dòng, cùng 8 file; chỉ khác định dạng và codec.
        flat = silver.repartition(8)
        flat.write.option('header', True).option('compression', 'none').csv(paths['csv'].as_posix())
        flat.write.option('compression', 'snappy').parquet(paths['parquet'].as_posix())

        def read(fmt):
            if fmt == 'csv':
                return C.read_csv(spark, paths[fmt], schema)
            return spark.read.schema(schema).parquet(paths[fmt].as_posix())
        label('verify')
        for fmt in ('csv', 'parquet'):
            if not C.same_rows(silver, read(fmt)):
                raise RuntimeError(f'{fmt} khác Silver, benchmark không hợp lệ')
        print('Dữ liệu logic của CSV và Parquet giống hệt Silver: PASS')

        disks = {fmt: C.disk(paths[fmt]) for fmt in FORMATS}
        runs, expected = [], {}

        def execute(name, fmt, kind):
            label(f'{kind} | {name} | {fmt}')
            start = perf_counter()
            rows = QUERIES[name](read(fmt)).collect()
            seconds = perf_counter() - start
            if rows != expected.setdefault(name, rows):
                raise RuntimeError(f'Kết quả {name}/{fmt} khác')
            return seconds

        for name in QUERIES:
            for fmt in FORMATS:
                execute(name, fmt, 'warmup')
                with (evidence / f'plan_{name}_{fmt}.txt').open('w', encoding='utf-8') as file, \
                        redirect_stdout(file):
                    QUERIES[name](read(fmt)).explain('formatted')
            for i in range(args.rounds):
                shift = i % len(FORMATS)
                for order, fmt in enumerate(FORMATS[shift:] + FORMATS[:shift], 1):
                    runs.append({'query': name, 'format': fmt, 'round': i + 1, 'order_in_round': order,
                                 'seconds': round(execute(name, fmt, 'bench'), 4), 'bytes': disks[fmt]['bytes'],
                                 'files': disks[fmt]['files']})
                    print(runs[-1], flush=True)
        env = C.environment(spark)
    finally:
        spark.stop()

    # Lượng dữ liệu Spark thực đọc, lấy từ event log.
    stages = stage_metrics.build(C.EVENTS / app_id)[0]
    summary = {}
    for name in QUERIES:
        for fmt in FORMATS:
            times = [r['seconds'] for r in runs if r['query'] == name and r['format'] == fmt]
            mine = [s for s in stages if s['description'] == f'bench | {name} | {fmt}']
            summary.setdefault(name, {})[fmt] = {
                'median_s': round(median(times), 4), 'min_s': min(times), 'max_s': max(times), 'runs_s': times,
                'input_mb_per_run': round(sum(s['input_mb'] for s in mine) / args.rounds, 3),
                'input_rows_per_run': sum(s['input_records'] for s in mine) // args.rounds}
        for fmt in FORMATS:
            summary[name][fmt]['speedup_vs_csv'] = round(
                summary[name]['csv']['median_s'] / summary[name][fmt]['median_s'], 2)
    for fmt in FORMATS:
        disks[fmt]['saving_vs_csv_pct'] = round(100 * (1 - disks[fmt]['bytes'] / disks['csv']['bytes']), 2)
    with (evidence / 'benchmark.csv').open('w', encoding='utf-8', newline='') as file:
        writer = csv.DictWriter(file, fieldnames=list(runs[0]))
        writer.writeheader()
        writer.writerows(runs)
    C.save(evidence / 'summary.json', {
        'source_build': latest['build_id'], 'day_filter': DAY, 'rounds': args.rounds, 'storage': disks,
        'queries': summary, 'codec': {'csv': 'none', 'parquet': 'snappy', 'parquet_by_day': 'snappy'},
        'environment': env, 'limits': 'Local mode, 1 máy, OS cache ấm và không được xóa. CSV và Parquet khác cả '
        'định dạng lẫn codec; parquet_by_day còn khác số file và thứ tự dòng.'})
    for name, item in summary.items():
        for fmt, value in item.items():
            print(name, fmt, value)
    print(disks, '\n->', C.rel(evidence))


if __name__ == '__main__':
    main()
