"""T01–T06 (Checkpoint 6, dùng lại cho Checkpoint 7): gọi đúng lệnh thật (run_pipeline.py, serve.py) trong sandbox.

    python tests/test_e2e.py          # fixture 17 dòng
    python tests/test_e2e.py --full   # thêm T03-full, T04-full trên PaySim thật (chạy pipeline thật 2 lần)
    python tests/test_e2e.py --part fixture --session X    # tách đôi --full: hai phần độc lập, cùng tên phiên
    python tests/test_e2e.py --part paysim  --session X    # thì gộp chung một bảng kết quả

Sandbox: output/cp6_tests/<phiên>/ (ngoài Git). Không đụng data/raw, metadata/ hay output/storage khi không có
--full. Kết quả: reports/test-results-checkpoint7.csv (chỉ ghi khi đủ cả 8 test); log: evidence/checkpoint7/tests/<phiên>/.
Bản của Checkpoint 6 (reports/test-results.csv, evidence/checkpoint6/) giữ nguyên, không bị ghi đè.
Exit 0 chỉ khi mọi test PASS; exit 2 khi máy thiếu Java, PySpark hoặc winutils (in rõ thiếu gì). Test không chạy được vì bước trước hỏng thì ghi BLOCKED.
"""
import argparse
from collections import Counter
import csv
from datetime import datetime, timezone
from decimal import Decimal as D
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))
import storage_common as C  # noqa: E402

SESSION = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
BOX = C.ROOT / 'output' / 'cp6_tests' / SESSION
EVIDENCE = C.ROOT / 'evidence' / 'checkpoint7' / 'tests' / SESSION
FIXTURES = C.ROOT / 'data' / 'fixtures'
EXPECTED = C.load(FIXTURES / 'expected.json')
RESULTS = []
ALL_TESTS = ('T01', 'T02', 'T03', 'T04', 'T05', 'T06', 'T03-full', 'T04-full')


def preflight():
    """Kiểm môi trường trước khi test. Trả về danh sách thứ còn thiếu kèm cách sửa."""
    problems = []
    print(f'Python {sys.version.split()[0]}: {sys.executable}')
    if not (3, 8) <= sys.version_info[:2] <= (3, 12):
        problems.append('Python phải từ 3.8 đến 3.12 (nhóm đã chạy 3.11 và 3.12). Tạo lại .venv bằng bản phù hợp.')
    try:
        import pyspark
        print(f'PySpark {pyspark.__version__}')
        if pyspark.__version__ != '3.5.9':
            problems.append('Cần pyspark 3.5.9: python -m pip install -r requirements.txt')
    except ImportError:
        problems.append('Chưa có pyspark trong Python này. Bật .venv rồi chạy: python -m pip install -r requirements.txt')
    C.prepare_env()
    home = os.environ.get('JAVA_HOME')
    java = str(Path(home) / 'bin' / 'java') if home else 'java'
    try:
        out = subprocess.run([java, '-version'], capture_output=True, text=True, errors='replace').stderr
        print(f'Java ({home or "PATH"}): {out.splitlines()[0] if out else "?"}')
        if 'version "17' not in out:
            problems.append('Cần Java 17. Cài JDK 17 rồi đặt JAVA_HOME trỏ vào thư mục JDK đó.')
    except OSError:
        problems.append(f'Không chạy được Java (JAVA_HOME={home}). Cài JDK 17 rồi đặt JAVA_HOME (thư mục chứa bin).')
    if os.name == 'nt':
        hadoop = os.environ.get('HADOOP_HOME')
        print(f'HADOOP_HOME: {hadoop}')
        for name in ('winutils.exe', 'hadoop.dll'):
            if not hadoop or not (Path(hadoop) / 'bin' / name).is_file():
                problems.append(f'Thiếu {name}: chép vào D:\\hadoop\\bin, hoặc đặt HADOOP_HOME tới thư mục chứa bin\\{name}.')
        # Spark nạp hadoop.dll qua PATH, kể cả khi HADOOP_HOME do người dùng tự đặt.
        if hadoop and not shutil.which('hadoop.dll', path=os.environ['PATH']) and \
                not any((Path(d) / 'hadoop.dll').is_file() for d in os.environ['PATH'].split(os.pathsep) if d):
            problems.append('hadoop.dll không nằm trong PATH. Chạy: $env:PATH = "$env:HADOOP_HOME\\bin;$env:PATH"')
    return problems


def why(result, out):
    """Lý do lỗi của một lệnh: lấy từ dòng RUN, không có thì lấy dòng lỗi cuối."""
    if 'error' in result and result['error']:
        return f'{result.get("failed_stage")}: {result["error"]}'
    lines = [line.strip() for line in out.splitlines() if 'Error' in line or 'Exception' in line]
    return lines[-1] if lines else 'xem log'


def call(label, *command):
    """Chạy một lệnh thật như người dùng, lưu toàn bộ output. Trả về (exit code, output, tên log)."""
    result = subprocess.run([sys.executable, *command], cwd=C.ROOT, env=dict(os.environ, PYTHONUTF8='1'),
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, encoding='utf-8',
                            errors='replace')
    EVIDENCE.mkdir(parents=True, exist_ok=True)
    log = EVIDENCE / f'{label}.log'
    log.write_text(f'$ python {" ".join(command)}\n{result.stdout}\nexit code: {result.returncode}\n',
                   encoding='utf-8')
    print(f'  {label}: exit {result.returncode}', flush=True)
    return result.returncode, result.stdout, log.name


def pipeline(label, config, log_dir):
    """Chạy run_pipeline.py; kết quả lấy từ dòng RUN cuối cùng."""
    code, out, log = call(label, 'src/run_pipeline.py', '--config', C.rel(config), '--log-dir', C.rel(log_dir))
    lines = [line for line in out.splitlines() if line.startswith('RUN ')]
    result = {**(json.loads(lines[-1][4:]) if lines else {}), 'exit': code, 'log': log}
    if code:
        result['why'] = why(result, out)
        print(f'    lý do: {result["why"]}', flush=True)
    return result


def answer(label, config, *query):
    """Hỏi tầng serving đúng như người dùng."""
    _, out, _ = call(label, 'src/serve.py', *query, '--config', C.rel(config), '--json')
    lines = [line for line in out.splitlines() if line.startswith('JSON ')]
    return json.loads(lines[-1][5:]) if lines else None


def record(test_id, owner, expected, actual, passed, *logs, blocked=False):
    status = 'BLOCKED' if blocked else ('PASS' if passed else 'FAIL')
    RESULTS.append({'test_id': test_id, 'expected': expected, 'actual': actual, 'status': status,
                    'evidence': '; '.join(f'{C.rel(EVIDENCE)}/{name}' for name in logs), 'owner': owner})
    print(f'[{status}] {test_id}: {actual}', flush=True)


def published_state(storage):
    """Băm con trỏ latest.json và toàn bộ file của bản đang phục vụ."""
    digest = hashlib.sha256((storage / 'latest.json').read_bytes())
    for path in sorted((C.ROOT / C.load(storage / 'latest.json')['dir']).rglob('*')):
        if path.is_file():
            digest.update(path.name.encode() + path.read_bytes())
    return digest.hexdigest()


def tables(spark, run):
    return {t: spark.read.parquet((C.ROOT / run['output'] / t).as_posix()) for t in ('silver', 'gold', 'rejects')}


def normal(rows):
    """Đưa số về cùng dạng để 60 và 60.000000 được coi là bằng nhau."""
    return [{k: D(str(v)) if k not in ('type', 'type_name_vi') else v for k, v in r.items()} for r in rows or []]


def fixture_tests():
    source, good = BOX / 'input.csv', BOX / 'config.json'
    BOX.mkdir(parents=True)
    shutil.copyfile(FIXTURES / 'transactions.csv', source)
    cfg = C.load(C.ROOT / 'config' / 'pipeline.fixture.json')
    cfg.update(source=C.rel(source), **{k: f'{C.rel(BOX)}/{v}' for k, v in (
        ('raw_root', 'raw'), ('metadata_dir', 'metadata'), ('storage_root', 'storage'), ('evidence_root', 'runs'))})
    C.save(good, cfg)
    storage, logs = BOX / 'storage', BOX / 'logs'

    def variant(name, **changes):
        C.save(BOX / f'{name}.json', {**cfg, **changes})
        return BOX / f'{name}.json'

    print('T01–T04: chạy hai lần', flush=True)
    r1 = pipeline('T01_run1', good, logs)
    days1, risk1 = answer('T01_serve_top_days', good, '--top-days'), answer('T01_serve_day1', good, '--day', '1')
    r2 = pipeline('T04_run2', good, logs)
    if r1['exit'] or r2['exit']:
        for test in ('T01', 'T02', 'T03', 'T04', 'T05', 'T06'):
            record(test, '', '', f'run1 exit={r1["exit"]}, run2 exit={r2["exit"]}; {r1.get("why") or r2.get("why")}', False, r1['log'], r2['log'],
                   blocked=test != 'T01')
        return

    print('T05: gây lỗi trong sandbox', flush=True)
    before = published_state(storage)
    faults = {}
    source.rename(BOX / 'input.hidden')
    faults['thiếu input'] = pipeline('T05a_missing_input', good, logs), 'ingest'
    (BOX / 'input.hidden').rename(source)
    (BOX / 'broken.json').write_text('{"source": ', encoding='utf-8')
    faults['config hỏng'] = pipeline('T05b_broken_config', BOX / 'broken.json', logs), 'config'
    original = source.read_bytes()
    source.write_bytes(original.replace(b'1000.10,C107', b'9000.10,C107'))
    faults['input bị sửa'] = pipeline('T05c_tampered_input', good, logs), 'ingest'
    source.write_bytes(original)
    # Silver và Gold đã ghi xong mới phát hiện lệch: chứng minh bản dở dang không được công bố.
    faults['tổng tiền lệch sau khi ghi Gold'] = pipeline(
        'T05d_total_mismatch', variant('mismatch', expected_total_amount='2851.11'), logs), 'build'
    # Sai kiểu dữ liệu (T02): snapshot khác, có SHA-256 hợp lệ của riêng nó, nên lỗi phải do bước đọc bắt được.
    bad = BOX / 'wrong_type.csv'
    bad.write_bytes(original.replace(b',100.50,', b',abc,'))
    sha = hashlib.sha256(bad.read_bytes()).hexdigest()
    C.save(BOX / 'wrong_type_source.json', {'dataset': 'wrong_type', 'snapshot_sha256': sha})
    wrong = pipeline('T02_wrong_type', variant(
        'wrong', source=C.rel(bad), source_meta=C.rel(BOX / 'wrong_type_source.json'), dataset='wrong_type',
        metadata_dir=f'{C.rel(BOX)}/metadata_wrong', expected_sha256=sha), logs)
    after = published_state(storage)
    days_fault = answer('T05_serve_after_faults', good, '--top-days')

    print('T06: khôi phục', flush=True)
    r6 = pipeline('T06_recovery', good, logs)
    days6 = answer('T06_serve_top_days', good, '--top-days')
    latest = C.load(storage / 'latest.json')['build_id']
    # Giống khi pull Git về: manifest.json trỏ tới bản raw chỉ có trên máy khác.
    manifest = BOX / 'metadata' / 'manifest.json'
    C.save(manifest, {**C.load(manifest), 'destination': f'{C.rel(BOX)}/raw/may_khac/input.csv'})
    r7 = pipeline('T06_foreign_manifest', good, logs)
    raw_files = len(list((BOX / 'raw').rglob('input.csv')))
    shutil.copyfile(logs / 'pipeline_runs.jsonl', EVIDENCE / 'pipeline_runs.jsonl')

    spark = C.get_spark('cp6-test', master='local[2]')
    try:
        spark.conf.set('spark.sql.shuffle.partitions', '4')
        one, two = tables(spark, r1), tables(spark, r2)
        gold = [[r[c] for c in EXPECTED['gold_columns']] for r in one['gold'].orderBy(*C.GOLD_KEY).collect()]
        wanted = [[v if i == 1 else D(str(v)) for i, v in enumerate(row)] for row in EXPECTED['gold']]
        gold = [[v if i == 1 else D(str(v)) for i, v in enumerate(row)] for row in gold]
        same_days = normal(days1) == normal(EXPECTED['top_fraud_days'])
        order = [r['type'] for r in risk1 or []]
        record('T01', 'Hương', 'Fixture 17 dòng: Gold 6 dòng × 8 cột và 2 truy vấn serving bằng kết quả tính tay',
               f'Gold khớp={gold == wanted}; serving ngày khớp={same_days}; thứ tự loại ngày 1={order}; '
               f'tổng tiền={r1["total_amount"]}',
               gold == wanted and same_days and order == EXPECTED['risk_day_1_order'],
               r1['log'], 'T01_serve_top_days.log', 'T01_serve_day1.log')

        reasons = dict(Counter(r['reject_reason'] for r in one['rejects'].collect()))
        record('T02', 'Hằng My', '9 dòng lỗi vào rejects đúng 7 loại lý do; sai kiểu dữ liệu thì job dừng ở build',
               f'rejects={reasons}; sai kiểu: exit={wrong["exit"]}, bước={wrong.get("failed_stage")}',
               reasons == EXPECTED['rejects_by_reason'] and wrong['exit'] == 1
               and wrong.get('failed_stage') == 'build' and 'alformed' in wrong.get('error', '').lower(),
               r1['log'], wrong['log'])

        # Đối chiếu độc lập: đếm dòng gốc bằng csv của Python, cộng tiền riêng ở từng tầng.
        with source.open(encoding='utf-8', newline='') as file:
            raw = len(list(csv.DictReader(file)))
        accepted, rejected = one['silver'].count(), one['rejects'].count()
        sums = [one['silver'].agg({'amount': 'sum'}).first()[0], one['gold'].agg({'total_amount': 'sum'}).first()[0]]
        fraud = [sum(D(r['fraud_amount']) for r in days1), D(EXPECTED['fraud_amount'])]
        record('T03', 'Dũng', '17 = 8 + 9; tổng tiền Silver = Gold = 2851.10; tiền gian lận serving = 1400.60',
               f'{raw} = {accepted} + {rejected}; Silver={sums[0]}, Gold={sums[1]}; serving={fraud[0]}',
               raw == accepted + rejected and accepted == EXPECTED['accepted']
               and sums == [D(EXPECTED['total_amount'])] * 2 and fraud[0] == fraud[1],
               r1['log'], 'T01_serve_top_days.log')

        same = {t: C.same_rows(one[t], two[t]) for t in one}
        record('T04', 'Dương', 'Lần 2 ingest SKIPPED_DUPLICATE, vẫn 1 bản raw; Silver, Gold, rejects giống hệt lần 1',
               f'ingest lần 2={r2["ingest_status"]}; số bản raw={raw_files}; giống hệt={same}',
               r2['ingest_status'] == 'SKIPPED_DUPLICATE' and raw_files == 1 and all(same.values())
               and r1['output'] != r2['output'], r1['log'], r2['log'])

        seen = {name: f'exit={r["exit"]} bước={r.get("failed_stage")}' for name, (r, _) in faults.items()}
        record('T05', 'Dương', 'Mỗi lỗi: exit 1, log nêu bước và lý do; latest.json và bản đang phục vụ không đổi',
               f'{seen}; bản đang phục vụ không đổi={before == after}; serving vẫn đúng={days_fault == days1}',
               all(r['exit'] == 1 and r.get('failed_stage') == stage and r.get('error') for r, stage in faults.values())
               and before == after and days_fault == days1,
               *(r['log'] for r, _ in faults.values()), 'T05_serve_after_faults.log', 'pipeline_runs.jsonl')

        same6 = {t: C.same_rows(one[t], df) for t, df in tables(spark, r6).items()} if r6['exit'] == 0 else {}
        record('T06', 'Dũng', 'Khôi phục input, chạy lại exit 0; kết quả giống hệt T01; latest.json trỏ bản mới. '
               'Manifest trỏ tới raw của máy khác: pipeline tự trỏ lại bản trên máy này',
               f'exit={r6["exit"]}; giống hệt T01={same6}; con trỏ đúng={latest == r6["run_id"]}; '
               f'serving giống T01={days6 == days1}; manifest của máy khác: exit={r7["exit"]}',
               bool(same6) and all(same6.values()) and latest == r6['run_id'] and days6 == days1
               and r7['exit'] == 0 and r7['total_amount'] == r1['total_amount'],
               r6['log'], 'T06_serve_top_days.log', r7['log'])
    finally:
        spark.stop()


def full_tests():
    """Chạy pipeline thật hai lần trên toàn bộ PaySim rồi đối chiếu độc lập."""
    import storage_pipeline as P  # cần pyspark nên chỉ import sau preflight
    print('T03-full, T04-full: PaySim 6.362.620 dòng', flush=True)
    config, logs = C.ROOT / 'config' / 'pipeline.json', C.ROOT / 'logs'
    cfg = C.load(config)
    a, b = pipeline('full_run1', config, logs), pipeline('full_run2', config, logs)
    names = 'Dũng', 'Dương'
    if a['exit'] or b['exit']:
        for test, owner in zip(('T03-full', 'T04-full'), names):
            record(test, owner, '', f'exit {a["exit"]}, {b["exit"]}', False, a['log'], b['log'], blocked=True)
        return
    bronze = C.ROOT / C.load(C.ROOT / cfg['metadata_dir'] / 'manifest.json')['destination']
    spark = C.get_spark('cp6-test-full')
    try:
        one, two = tables(spark, a), tables(spark, b)
        ours = {(r['day_index'], r['type']): [r['txn_count'], int(r['total_amount'] * 100), r['fraud_count'],
                                              int(r['fraud_amount'] * 100)] for r in one['gold'].collect()}
        theirs = P.recompute_without_spark(bronze)
        different = sum(ours.get(k) != theirs.get(k) for k in set(ours) | set(theirs))
        cp3 = P.cells_differing_from_cp3(one['gold'])
        record('T03-full', names[0], '6362620 = accepted + rejected; 152 nhóm × 4 KPI bằng bản tính lại từ CSV '
               'không dùng Spark; 50 nhóm CP3 đã lưu: 0 ô khác',
               f'{a["rows_in"]} = {a["rows_accepted"]} + {a["rows_rejected"]}; số nhóm lệch={different}/{len(theirs)}; '
               f'so CP3: {cp3[0]} nhóm, {cp3[1]} ô khác; tổng tiền={a["total_amount"]}; gian lận={a["fraud_count"]}',
               a['rows_in'] == a['rows_accepted'] + a['rows_rejected'] == cfg['expected_rows']
               and different == 0 and cp3 == (50, 0), a['log'])
        same = {t: C.same_rows(one[t], two[t]) for t in one}
        record('T04-full', names[1], 'Hai lần chạy cùng snapshot: ingest bỏ qua bản trùng; exceptAll hai chiều = 0 dòng',
               f'{a["run_id"]} và {b["run_id"]}; ingest lần 2={b["ingest_status"]}; giống hệt={same}',
               all(same.values()) and b['ingest_status'] == 'SKIPPED_DUPLICATE', a['log'], b['log'])
    finally:
        spark.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--full', action='store_true', help='Chạy thêm trên toàn bộ PaySim.')
    parser.add_argument('--part', choices=('fixture', 'paysim'), help='Chỉ chạy một nửa của --full.')
    parser.add_argument('--session', default=SESSION, help='Tên phiên, để gộp kết quả hai phần.')
    args = parser.parse_args()
    global BOX, EVIDENCE
    BOX, EVIDENCE = BOX.parent / args.session, EVIDENCE.parent / args.session
    problems = preflight()
    if problems:
        print('\nMÔI TRƯỜNG CHƯA ĐỦ, chưa chạy test nào:')
        for problem in problems:
            print(f'  - {problem}')
        return 2
    if args.part != 'paysim':
        fixture_tests()
    if args.full or args.part == 'paysim':
        full_tests()
    # Gộp với phần kia của cùng phiên (nếu có). Đủ 8 test mới ghi bảng nộp.
    table = EVIDENCE / 'test-results.csv'
    if table.is_file():
        with table.open(encoding='utf-8', newline='') as file:
            RESULTS.extend(r for r in csv.DictReader(file) if r['test_id'] not in {x['test_id'] for x in RESULTS})
    RESULTS.sort(key=lambda r: ALL_TESTS.index(r['test_id']))
    complete = {r['test_id'] for r in RESULTS} == set(ALL_TESTS)
    for path in [table] + ([C.ROOT / 'reports' / 'test-results-checkpoint7.csv'] if complete else []):
        with path.open('w', encoding='utf-8', newline='') as file:
            writer = csv.DictWriter(file, fieldnames=list(RESULTS[0]))
            writer.writeheader()
            writer.writerows(RESULTS)
    passed = sum(r['status'] == 'PASS' for r in RESULTS)
    print(f'\nKẾT QUẢ: {passed}/{len(RESULTS)} PASS -> {C.rel(EVIDENCE)}')
    return int(passed != len(RESULTS))


if __name__ == '__main__':
    sys.exit(main())
