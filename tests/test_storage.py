"""Test quality gate CP5 bằng dữ liệu bẩn tự dựng. PaySim thật có 0 dòng bị loại, nên chỉ chạy dữ liệu thật
thì không chứng minh được các quy tắc reject có hoạt động.

    python tests/test_storage.py      # exit 0 = PASS
"""
from decimal import Decimal as D
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))
import storage_common as C  # noqa: E402


def row(**over):
    """Một giao dịch hợp lệ; over ghi đè từng cột để tạo lỗi."""
    base = dict(step=1, type='TRANSFER', amount=D('10.50'), nameOrig='C1', oldbalanceOrg=D('0'),
                newbalanceOrig=D('0'), nameDest='C2', oldbalanceDest=D('0'), newbalanceDest=D('0'),
                isFraud=0, isFlaggedFraud=0)
    base.update(over)
    return tuple(base.values())


def main():
    """Chạy mọi ca, báo đủ rồi mới trả exit code."""
    spark = C.get_spark('cp5-test', master='local[2]')
    failed = 0

    def check(name, expected, actual):
        nonlocal failed
        failed += expected != actual
        print(f'[{"PASS" if expected == actual else "FAIL"}] {name}: expected={expected} actual={actual}')
    try:
        spark.conf.set('spark.sql.shuffle.partitions', '4')
        dim = C.read_dim(spark, C.ROOT / 'config' / 'dim_transaction_type.csv')
        good = [row(nameOrig='G1'), row(nameOrig='G2', type=' transfer ', isFraud=1),
                row(nameOrig='G3', amount=D('0'), isFraud=1), row(nameOrig='G4', step=24),
                row(nameOrig='G5', step=25)]
        bad = [row(nameOrig='B1', amount=None), row(nameOrig=None), row(nameOrig='  '), row(nameOrig='B2', step=0),
               row(nameOrig='B3', amount=D('-1')), row(nameOrig='B4', isFraud=2), row(nameOrig='B5', type='CRYPTO'),
               row(nameOrig='B6'), row(nameOrig='B6', amount=D('99'))]
        raw = spark.createDataFrame(good + bad, C.bronze_schema())
        silver, rejects = C.split_silver(raw, dim)
        check('input = accepted + rejected', (14, 5, 9), (raw.count(), silver.count(), rejects.count()))
        check('lý do reject', sorted(['null_value', 'null_value', 'blank_text', 'step_below_1', 'negative_amount',
                                      'bad_flag', 'unknown_type', 'duplicate_key', 'duplicate_key']),
              sorted(r['reject_reason'] for r in rejects.collect()))
        check('giữ amount = 0', 1, silver.filter('amount = 0').count())
        days = {r['nameOrig']: (r['day_index'], r['hour_index']) for r in silver.collect()}
        check('step 24 -> ngày 1 giờ 23; step 25 -> ngày 2 giờ 0', ((1, 23), (2, 0)), (days['G4'], days['G5']))
        gold = {(r['day_index'], r['type']): (r['txn_count'], r['total_amount'], r['fraud_count'],
                                              r['fraud_amount'], r['fraud_rate_pct'])
                for r in C.to_gold(silver, dim).collect()}
        check('KPI gold tính tay', {(1, 'TRANSFER'): (4, D('31.50'), 2, D('10.50'), D('50')),
                                    (2, 'TRANSFER'): (1, D('10.50'), 0, D('0'), D('0'))}, gold)
        check('same_rows phát hiện dòng bị nhân đôi', False, C.same_rows(silver, silver.union(silver)))
    finally:
        spark.stop()
    print('RESULT:', 'FAIL' if failed else 'PASS')
    return int(failed > 0)


if __name__ == '__main__':
    sys.exit(main())
