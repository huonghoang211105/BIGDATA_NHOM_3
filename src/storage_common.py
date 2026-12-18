"""Phần dùng chung của Checkpoint 5: SparkSession, schema, quy tắc Silver và công thức Gold.

Các hàm biến đổi chỉ nhận và trả DataFrame nên tests/test_storage.py kiểm được bằng dữ liệu bẩn tự dựng.
"""
from functools import reduce
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys

# Console Windows mặc định cp1252, không in được tiếng Việt khi chuyển hướng ra file.
for _stream in (sys.stdout, sys.stderr):
    if hasattr(_stream, 'reconfigure'):
        _stream.reconfigure(encoding='utf-8', errors='replace')

ROOT = Path(__file__).resolve().parents[1]
STORAGE = ROOT / 'output' / 'storage'
LATEST = STORAGE / 'latest.json'
EVIDENCE = ROOT / 'evidence' / 'checkpoint5'
EVENTS = ROOT / 'logs' / 'spark-events'
# PaySim không có transaction_id. Đã đo: (step, nameOrig) còn 47 cặp trùng, bộ ba này thì duy nhất.
KEY = ['step', 'nameOrig', 'nameDest']
GOLD_KEY = ['day_index', 'type']


def prepare_env():
    """Tự tìm HADOOP_HOME và JDK portable trên Windows nếu biến môi trường chưa đặt."""
    os.environ['PYSPARK_PYTHON'] = os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable
    if os.name == 'nt' and 'HADOOP_HOME' not in os.environ:
        for cand in (Path('D:/hadoop'), Path('C:/hadoop')):
            if (cand / 'bin' / 'winutils.exe').is_file():
                os.environ['HADOOP_HOME'] = str(cand)
                os.environ['PATH'] = f"{cand / 'bin'}{os.pathsep}{os.environ.get('PATH', '')}"
                break
    # JDK portable: chỉ dùng khi máy chưa có Java.
    if os.name == 'nt' and 'JAVA_HOME' not in os.environ and not shutil.which('java'):
        for cand in sorted(Path('D:/bigdata_tools').glob('jdk-17*')):
            os.environ['JAVA_HOME'] = str(cand)
            os.environ['PATH'] = f"{cand / 'bin'}{os.pathsep}{os.environ['PATH']}"


def get_spark(app, event_log=False, master='local[*]'):
    """SparkSession local, driver 4g."""
    prepare_env()
    from pyspark.sql import SparkSession
    builder = (SparkSession.builder.master(master).appName(app)
               .config('spark.driver.memory', '4g').config('spark.ui.showConsoleProgress', 'false'))
    if event_log:
        EVENTS.mkdir(parents=True, exist_ok=True)
        builder = (builder.config('spark.eventLog.enabled', 'true')
                   .config('spark.eventLog.dir', EVENTS.as_uri()))
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel('ERROR')
    return spark


def environment(spark):
    """Môi trường chạy, ghi kèm mọi evidence. git_dirty = code đang có thay đổi chưa commit."""
    def git(*args):
        return subprocess.run(['git', *args], cwd=ROOT, capture_output=True, text=True).stdout.strip()
    return {'git_commit': git('rev-parse', 'HEAD'),
            'git_dirty': bool(git('status', '--porcelain', '--', 'src', 'sql', 'config')),
            'spark': spark.version, 'python': platform.python_version(),
            'java': spark.sparkContext._jvm.System.getProperty('java.version'),
            'os': platform.platform(), 'logical_cpus': os.cpu_count(),
            'master': spark.sparkContext.master, 'driver_memory': spark.conf.get('spark.driver.memory'),
            'shuffle_partitions': spark.conf.get('spark.sql.shuffle.partitions'),
            'aqe': spark.conf.get('spark.sql.adaptive.enabled')}


def bronze_schema():
    """11 cột PaySim; tiền dùng DECIMAL để tổng không lệch."""
    from pyspark.sql import types as T
    money = T.DecimalType(20, 2)
    return T.StructType([T.StructField(n, t, True) for n, t in [
        ('step', T.IntegerType()), ('type', T.StringType()), ('amount', money),
        ('nameOrig', T.StringType()), ('oldbalanceOrg', money), ('newbalanceOrig', money),
        ('nameDest', T.StringType()), ('oldbalanceDest', money), ('newbalanceDest', money),
        ('isFraud', T.IntegerType()), ('isFlaggedFraud', T.IntegerType())]])


def read_csv(spark, path, schema):
    """FAILFAST: sai kiểu dữ liệu nghĩa là vỡ hợp đồng input nên dừng, không âm thầm đổi thành null."""
    return (spark.read.schema(schema).option('header', True).option('enforceSchema', False)
            .option('mode', 'FAILFAST').csv(Path(path).as_posix()))


def read_dim(spark, path):
    """Dimension 5 loại giao dịch, dùng lại của CP3."""
    from pyspark.sql import functions as F
    return (read_csv(spark, path, 'type string, type_name_vi string, flow_group string')
            .withColumn('type', F.upper(F.trim('type'))))


def split_silver(raw, dim, persist=False):
    """Bronze -> (silver, rejects). Mỗi dòng input đi vào đúng một trong hai bảng.

    persist=True (CP6): giữ bảng đã phân loại để lần ghi rejects không phải đọc và phân loại lại CSV.

    rejects có thêm reject_reason. Mọi bản của khóa trùng đều bị cách ly (không tự chọn bản nào đúng).
    amount = 0 vẫn hợp lệ: cả 16 dòng như vậy trong PaySim đều là gian lận.
    """
    from pyspark.sql import functions as F
    names = raw.columns
    df = raw
    for name in ('type', 'nameOrig', 'nameDest'):
        df = df.withColumn(name, F.trim(name))
    df = df.withColumn('type', F.upper('type'))
    duplicated = (df.groupBy(*KEY).count().filter('count > 1').select(*KEY)
                  .withColumn('_dup', F.lit(True)))
    known = dim.select('type').distinct().withColumn('_known', F.lit(True))
    df = (df.join(F.broadcast(duplicated), KEY, 'left').join(F.broadcast(known), 'type', 'left')
          .select(*names, '_dup', '_known'))
    has_null = reduce(lambda a, b: a | b, [F.col(c).isNull() for c in names])
    has_blank = reduce(lambda a, b: a | b, [F.col(c) == '' for c in ('type', 'nameOrig', 'nameDest')])
    rules = [('null_value', has_null), ('blank_text', has_blank), ('step_below_1', F.col('step') < 1),
             ('negative_amount', F.col('amount') < 0),
             ('bad_flag', ~F.col('isFraud').isin(0, 1) | ~F.col('isFlaggedFraud').isin(0, 1)),
             ('unknown_type', F.col('_known').isNull()), ('duplicate_key', F.col('_dup').isNotNull())]
    # when(null) không khớp và concat_ws bỏ qua null, nên so sánh với null không thể làm mất dòng.
    df = df.withColumn('reject_reason', F.concat_ws(',', *[F.when(rule, F.lit(n)) for n, rule in rules]))
    if persist:
        df = df.persist()
    silver = (df.filter(F.col('reject_reason') == '').select(*names)
              .withColumn('hour_index', F.pmod(F.col('step') - 1, F.lit(24)))
              .withColumn('day_index', (F.floor((F.col('step') - 1) / 24) + 1).cast('int')))
    return silver, df.filter(F.col('reject_reason') != '').select(*names, 'reject_reason')


def to_gold(silver, dim):
    """Silver -> Gold daily_type. Grain: 1 dòng = 1 ngày mô phỏng x 1 loại giao dịch.

    Tổng hợp TRƯỚC rồi mới join dim, nên dim không thể nhân dòng giao dịch (tránh double count).
    """
    from pyspark.sql import functions as F
    fraud_money = F.when(F.col('isFraud') == 1, F.col('amount')).otherwise(F.lit(0).cast('decimal(20,2)'))
    return (silver.groupBy(*GOLD_KEY).agg(
                F.count('*').alias('txn_count'), F.sum('amount').alias('total_amount'),
                F.round(F.avg('amount'), 2).alias('avg_amount'), F.sum('isFraud').alias('fraud_count'),
                F.sum(fraud_money).alias('fraud_amount'))
            .withColumn('fraud_rate_pct', F.round(F.col('fraud_count') * 100.0 / F.col('txn_count'), 6))
            .join(F.broadcast(dim), 'type', 'left')
            .select('day_index', 'type', 'type_name_vi', 'flow_group', 'txn_count', 'total_amount',
                    'avg_amount', 'fraud_count', 'fraud_amount', 'fraud_rate_pct'))


def same_rows(a, b):
    """Cùng cột, kiểu và cùng tập dòng (kể cả số lần lặp), không quan tâm thứ tự hay file."""
    if a.dtypes != b.dtypes:
        return False
    return a.exceptAll(b).limit(1).count() == 0 and b.exceptAll(a).limit(1).count() == 0


def disk(path):
    """Thống kê file dữ liệu (bỏ _SUCCESS và .crc)."""
    sizes = [p.stat().st_size for p in Path(path).rglob('part-*') if p.is_file() and p.suffix != '.crc']
    return {'bytes': sum(sizes), 'files': len(sizes),
            'min_file_bytes': min(sizes, default=0), 'max_file_bytes': max(sizes, default=0)}


def rel(path):
    """Đường dẫn tương đối theo gốc repo."""
    return Path(path).resolve().relative_to(ROOT).as_posix()


def save(path, value):
    """Ghi JSON UTF-8; Decimal thành chuỗi để không mất chữ số."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str) + '\n', encoding='utf-8')


def load(path):
    """Đọc JSON."""
    return json.loads(Path(path).read_text(encoding='utf-8-sig'))


def run_sql(spark, name, gold, **params):
    """Chạy sql/<name>.sql trên bảng Gold."""
    gold.createOrReplaceTempView('daily_type')
    return spark.sql((ROOT / 'sql' / f'{name}.sql').read_text(encoding='utf-8'), args=params)
