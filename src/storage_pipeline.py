"""Checkpoint 5: Bronze -> Silver -> Gold -> Serving, kèm quality gate và chạy lại.

    python src/storage_pipeline.py            # 2 lần build độc lập từ cùng snapshot rồi so kết quả
    python src/storage_pipeline.py --day 17   # ngày dùng cho truy vấn serving mẫu

Mỗi lần build ghi vào thư mục mới output/storage/<build_id>/{silver,gold,rejects}: không append, không ghi
đè. output/storage/latest.json chỉ được cập nhật khi MỌI kiểm tra PASS, nên serving không thấy bản dở dang.
Evidence nhẹ: evidence/checkpoint5/<build_id lần 1>/.
"""
import argparse
from contextlib import redirect_stdout
import csv
from datetime import datetime, timezone
from decimal import Decimal
from time import perf_counter
import uuid

import storage_common as C
from quality_report import sha256

CHECKS = []


def check(name, expected, actual):
    """Ghi một kiểm tra; sai thì dừng ngay để latest.json không trỏ vào dữ liệu lỗi."""
    ok = expected == actual
    CHECKS.append({'check': name, 'expected': expected, 'actual': actual, 'status': 'PASS' if ok else 'FAIL'})
    print(f'[{"PASS" if ok else "FAIL"}] {name}: expected={expected} actual={actual}', flush=True)
    if not ok:
        raise RuntimeError(f'Quality gate FAIL: {name}')


def build(spark, bronze, dim_path, expected, root=None, build_id=None, persist=False):
    """Một lần build đầy đủ vào thư mục mới, rồi kiểm trên dữ liệu đọc lại từ đĩa.

    root, build_id, persist do src/run_pipeline.py (CP6) truyền vào; mặc định giữ hành vi CP5.
    """
    from pyspark.sql import functions as F
    build_id = build_id or datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ_') + uuid.uuid4().hex[:8]
    out = (root or C.STORAGE) / build_id
    print(f'\n=== BUILD {build_id} ===', flush=True)
    started = perf_counter()
    raw, dim = C.read_csv(spark, bronze, C.bronze_schema()), C.read_dim(spark, dim_path)
    check('dimension: khóa type duy nhất', dim.count(), dim.select('type').distinct().count())
    silver, rejects = C.split_silver(raw, dim, persist)
    # repartition theo ngày: mỗi ngày đúng 1 file, tránh 31 ngày x N task file nhỏ.
    (silver.repartition(31, 'day_index').sortWithinPartitions('day_index', *C.KEY)
     .write.mode('errorifexists').partitionBy('day_index').option('compression', 'snappy')
     .parquet((out / 'silver').as_posix()))
    rejects.write.mode('errorifexists').parquet((out / 'rejects').as_posix())
    if persist:
        spark.catalog.clearCache()  # các kiểm tra bên dưới phải đọc lại từ đĩa, không từ cache
    silver = spark.read.parquet((out / 'silver').as_posix())
    rejects = spark.read.parquet((out / 'rejects').as_posix())
    (C.to_gold(silver, dim).coalesce(1).sortWithinPartitions(*C.GOLD_KEY)
     .write.mode('errorifexists').option('compression', 'snappy').parquet((out / 'gold').as_posix()))
    gold = spark.read.parquet((out / 'gold').as_posix())
    seconds = round(perf_counter() - started, 3)

    n_in, n_ok, n_bad = raw.count(), silver.count(), rejects.count()
    check('bronze: số dòng = config', expected['expected_rows'], n_in)
    check('input = accepted + rejected', n_in, n_ok + n_bad)
    nulls = silver.select([F.sum(F.col(c).isNull().cast('int')).alias(c) for c in silver.columns]).first()
    check('silver: tổng số null', 0, sum(nulls))
    check('silver: khóa (step,nameOrig,nameDest) duy nhất', n_ok, silver.select(*C.KEY).distinct().count())
    s = silver.agg(F.sum('amount').alias('amount'), F.sum('isFraud').alias('fraud')).first()
    g = gold.agg(F.count('*').alias('groups'), F.sum('txn_count').alias('txn'),
                 F.sum('total_amount').alias('amount'), F.sum('fraud_count').alias('fraud'),
                 F.sum('fraud_amount').alias('fraud_amount')).first()
    check('gold: grain (day_index,type) duy nhất', g['groups'], gold.select(*C.GOLD_KEY).distinct().count())
    check('gold: số dòng thiếu tên loại', 0, gold.filter('type_name_vi IS NULL').count())
    check('gold: số nhóm = config', expected['expected_groups'], g['groups'])
    check('gold = silver: số giao dịch', n_ok, g['txn'])
    check('gold = silver: tổng tiền', s['amount'], g['amount'])
    check('gold = silver: số gian lận', s['fraud'], g['fraud'])
    check('gold: tổng tiền = config', Decimal(expected['expected_total_amount']), g['amount'])
    check('gold: số gian lận = config', expected['expected_fraud_rows'], g['fraud'])
    return {'id': build_id, 'dir': out, 'silver': silver, 'gold': gold, 'rejects': rejects,
            'summary': {'build_id': build_id, 'seconds_write': seconds, 'input': n_in, 'accepted': n_ok,
                        'rejected': n_bad, 'gold_rows': g['groups'], 'total_amount': g['amount'],
                        'fraud_count': g['fraud'], 'fraud_amount': g['fraud_amount'],
                        'silver_disk': C.disk(out / 'silver'), 'gold_disk': C.disk(out / 'gold')}}


def recompute_without_spark(path):
    """Tính lại KPI trực tiếp từ Bronze bằng Python thuần: kiểm độc lập, không dùng chung code với Spark."""
    groups = {}
    with path.open(encoding='utf-8', newline='') as stream:
        reader = csv.reader(stream)
        next(reader)
        for row in reader:
            cents = int(Decimal(row[2]) * 100)
            item = groups.setdefault(((int(row[0]) - 1) // 24 + 1, row[1]), [0, 0, 0, 0])
            item[0] += 1
            item[1] += cents
            if row[9] == '1':
                item[2] += 1
                item[3] += cents
    return groups


def cells_differing_from_cp3(gold):
    """So 50 nhóm KPI mà CP3 đã lưu trong Git với Gold mới. Trả về (số dòng so, số ô khác)."""
    old = C.load(next((C.ROOT / 'evidence' / 'checkpoint3').glob('*_65a10a1a')) / 'sample_output.json')
    new = {(r['day_index'], r['type']): r.asDict() for r in gold.collect()}

    def differs(a, b):
        return a != b if isinstance(b, str) else Decimal(str(a)) != Decimal(str(b))
    return len(old), sum(differs(value, new[(row['day_index'], row['type'])][name])
                         for row in old for name, value in row.items())


def main():
    """Build hai lần, so hai lần, kiểm serving, ghi evidence rồi mới công bố latest.json."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--day', type=int, default=17, choices=range(1, 32), metavar='1..31',
                        help='Ngày mô phỏng cho truy vấn serving mẫu.')
    args = parser.parse_args()
    cfg = C.load(C.ROOT / 'config' / 'config.json')
    manifest = C.load(C.ROOT / cfg['input_manifest'])
    bronze, dim_path = C.ROOT / manifest['destination'], C.ROOT / cfg['dimension']
    check('bronze: manifest SUCCESS', 'SUCCESS', manifest['status'])
    check('bronze: SHA-256 trước khi chạy', cfg['expected_sha256'], sha256(bronze))
    spark = C.get_spark('checkpoint5-storage')
    try:
        a = build(spark, bronze, dim_path, cfg)
        b = build(spark, bronze, dim_path, cfg)
        print('\n=== RERUN & SERVING ===', flush=True)
        for table in ('silver', 'gold', 'rejects'):
            check(f'rerun: {table} hai lần build giống hệt', True, C.same_rows(a[table], b[table]))

        from_gold = {(r['day_index'], r['type']): [r['txn_count'], int(r['total_amount'] * 100), r['fraud_count'],
                                                   int(r['fraud_amount'] * 100)] for r in a['gold'].collect()}
        check('gold = tính lại bằng Python thuần (152 nhóm x 4 KPI)', True,
              from_gold == recompute_without_spark(bronze))

        check('gold = output CP3 đã lưu (số dòng so, số ô khác)', (50, 0), cells_differing_from_cp3(a['gold']))

        evidence = C.EVIDENCE / a['id']
        # Serving đọc Gold; đối chiếu bằng cùng SQL trên KPI tính lại từ Silver.
        recomputed = C.to_gold(a['silver'], C.read_dim(spark, dim_path))
        for name, params in (('risk_by_type', {'day': args.day}), ('top_fraud_days', {})):
            served = [r.asDict() for r in C.run_sql(spark, name, a['gold'], **params).collect()]
            expected = [r.asDict() for r in C.run_sql(spark, name, recomputed, **params).collect()]
            check(f'serving {name}: có kết quả', True, len(served) > 0)
            check(f'serving {name}: khớp Silver', True, served == expected)
            C.save(evidence / f'serving_{name}.json', {'params': params, 'source': C.rel(a['dir'] / 'gold'),
                                                       'snapshot_sha256': manifest['sha256'], 'rows': served})
        check('bronze: SHA-256 sau khi chạy không đổi', cfg['expected_sha256'], sha256(bronze))

        with (evidence / 'schemas.txt').open('w', encoding='utf-8') as file, redirect_stdout(file):
            for table in ('silver', 'gold', 'rejects'):
                print(f'{table}: {C.rel(a["dir"] / table)}')
                a[table].printSchema()
        C.save(evidence / 'sample_silver.json',
               [r.asDict() for r in a['silver'].orderBy(*C.KEY).limit(5).collect()])
        with (evidence / 'gold_daily_type.csv').open('w', encoding='utf-8', newline='') as file:
            writer = csv.writer(file)
            writer.writerow(a['gold'].columns)
            writer.writerows(a['gold'].orderBy(*C.GOLD_KEY).collect())
        rows_per_day = {r['day_index']: r['count'] for r in a['silver'].groupBy('day_index').count().collect()}
        with (evidence / 'silver_files.csv').open('w', encoding='utf-8', newline='') as file:
            writer = csv.writer(file)
            writer.writerow(['day_index', 'rows', 'files', 'bytes'])
            for day in sorted(rows_per_day):
                d = C.disk(a['dir'] / 'silver' / f'day_index={day}')
                writer.writerow([day, rows_per_day[day], d['files'], d['bytes']])
        C.save(evidence / 'quality.json', {
            'overall': 'PASS', 'checks_total': len(CHECKS), 'bronze': {
                'path': manifest['destination'], 'raw_run_id': manifest['run_id'], 'sha256': manifest['sha256'],
                'bytes': manifest['bytes']},
            'builds': [a['summary'], b['summary']], 'environment': C.environment(spark), 'checks': CHECKS})
        C.save(C.LATEST, {'build_id': a['id'], 'dir': C.rel(a['dir']), 'raw_run_id': manifest['run_id'],
                          'snapshot_sha256': manifest['sha256'], 'evidence': C.rel(evidence)})
        print(f'\nOVERALL: PASS ({len(CHECKS)} checks) -> {C.rel(evidence)}')
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
