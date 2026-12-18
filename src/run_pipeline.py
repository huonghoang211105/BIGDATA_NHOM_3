"""Checkpoint 6: một lệnh chạy từ nguồn đến serving.

    python src/run_pipeline.py                                         # PaySim thật, config/pipeline.json
    python src/run_pipeline.py --config config/pipeline.fixture.json   # 17 dòng mẫu, không cần tải dữ liệu
    python src/run_pipeline.py --status                                # theo dõi: các lần chạy gần nhất

Các bước: config -> ingest -> verify_bronze -> build (Silver, Gold, quality gate) -> serving -> publish.
Bước nào lỗi thì dừng, exit 1 và KHÔNG đổi latest.json, nên người dùng vẫn đọc kết quả đúng trước đó.
Mỗi lần chạy, kể cả lỗi, thêm một dòng vào <log-dir>/pipeline_runs.jsonl.
"""
import argparse
from datetime import datetime, timezone
import hashlib
import os
from pathlib import Path
from statistics import median
import subprocess
import sys
from time import perf_counter
import traceback
import uuid
import json

import storage_common as C
import storage_pipeline as P
from quality_report import sha256

RUNS = 'pipeline_runs.jsonl'
REQUIRED = {'source', 'source_meta', 'dataset', 'raw_root', 'metadata_dir', 'storage_root', 'evidence_root',
            'dimension', 'persist_classified', 'serving_day', 'expected_sha256', 'expected_rows',
            'expected_fraud_rows', 'expected_groups', 'expected_total_amount'}


def code_sha256():
    """Băm code và SQL (không tính kiểu xuống dòng), để đối chiếu evidence với commit nộp sau này."""
    digest = hashlib.sha256()
    for path in sorted([*C.ROOT.glob('src/*.py'), *C.ROOT.glob('sql/*.sql')], key=lambda p: p.as_posix()):
        digest.update(C.rel(path).encode() + b'\0' + path.read_bytes().replace(b'\r\n', b'\n'))
    return digest.hexdigest()


def now():
    return datetime.now(timezone.utc)


def read_config(path):
    """Đọc config và kiểm đủ khóa trước khi chạm vào dữ liệu."""
    cfg = C.load(path)
    missing = sorted(REQUIRED - set(cfg))
    if missing:
        raise ValueError(f'Config thiếu khóa: {", ".join(missing)}')
    return cfg


def ingest(cfg, log_dir):
    """Gọi đúng script ingest của CP2. Trùng snapshot thì SKIPPED_DUPLICATE, không copy thêm."""
    result = subprocess.run(
        [sys.executable, 'src/ingest_paysim.py', '--source', cfg['source'], '--dataset', cfg['dataset'],
         '--raw-root', cfg['raw_root'], '--metadata-dir', cfg['metadata_dir'], '--source-meta', cfg['source_meta'],
         '--log-dir', str(log_dir), '--no-spark'],  # bước build đọc và đếm lại toàn bộ bằng Spark FAILFAST
        cwd=C.ROOT, env=dict(os.environ, PYTHONUTF8='1'), stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        text=True, encoding='utf-8', errors='replace')
    print(result.stdout, flush=True)
    if result.returncode:
        reason = [line for line in result.stdout.splitlines() if 'INGESTION FAILED' in line]
        raise RuntimeError(reason[-1] if reason else 'Ingest lỗi')
    return 'SKIPPED_DUPLICATE' if '\nSKIPPED_DUPLICATE' in result.stdout else 'SUCCESS'


def fingerprint(built):
    """Dấu vân tay nội dung, không phụ thuộc thứ tự dòng hay file. Dùng để so nhanh giữa các lần chạy."""
    from pyspark.sql import functions as F
    rows = sorted(map(str, built['gold'].collect()))
    silver = built['silver']
    total = silver.agg(F.sum(F.xxhash64(*sorted(silver.columns)).cast('decimal(38,0)'))).first()[0]
    return {'gold_sha256': hashlib.sha256('\n'.join(rows).encode()).hexdigest(), 'silver_hash_sum': str(total)}


def serve(spark, cfg, built, dim_path):
    """Chạy các truy vấn nghiệp vụ trên Gold, đối chiếu với cùng SQL trên KPI tính lại từ Silver."""
    recomputed = C.to_gold(built['silver'], C.read_dim(spark, dim_path))
    answers = {}
    for name, params in (('risk_by_type', {'day': cfg['serving_day']}), ('top_fraud_days', {})):
        rows = [r.asDict() for r in C.run_sql(spark, name, built['gold'], **params).collect()]
        check = [r.asDict() for r in C.run_sql(spark, name, recomputed, **params).collect()]
        P.check(f'serving {name}: có kết quả', True, len(rows) > 0)
        P.check(f'serving {name}: khớp Silver', True, rows == check)
        answers[name] = {'params': params, 'rows': rows}
    return answers


def publish(path, value):
    """Đổi con trỏ bằng os.replace: người đọc thấy bản cũ hoặc bản mới, không thấy file ghi dở."""
    temp = path.with_name(path.name + '.tmp')
    C.save(temp, value)
    os.replace(temp, path)


def run(config_path, log_dir):
    """Chạy các bước, trả về bản ghi log (status SUCCESS hoặc FAILED)."""
    started, clock = now(), perf_counter()
    run_id = started.strftime('%Y%m%dT%H%M%SZ_') + uuid.uuid4().hex[:8]
    record = {'run_id': run_id, 'started_at': started.isoformat(), 'status': 'FAILED', 'config': str(config_path),
              'code_sha256': code_sha256(), 'stages_sec': {}}
    stage, spark = 'config', None

    def timed(name, function, *args):
        nonlocal stage
        stage = name
        print(f'\n##### [{run_id}] {name}', flush=True)
        start = perf_counter()
        value = function(*args)
        record['stages_sec'][name] = round(perf_counter() - start, 3)
        return value

    try:
        cfg = timed('config', read_config, C.ROOT / config_path)
        record['config_values'] = cfg
        dim_path, storage = C.ROOT / cfg['dimension'], C.ROOT / cfg['storage_root']
        C.prepare_env()
        record['ingest_status'] = timed('ingest', ingest, cfg, log_dir)

        def verify():
            manifest = C.load(C.ROOT / cfg['metadata_dir'] / 'manifest.json')
            bronze = C.ROOT / manifest['destination']
            P.check('bronze: manifest SUCCESS', 'SUCCESS', manifest['status'])
            P.check('bronze: SHA-256 file = config', cfg['expected_sha256'], sha256(bronze))
            return manifest, bronze
        manifest, bronze = timed('verify_bronze', verify)
        record.update(snapshot_sha256=manifest['sha256'], input_bytes=manifest['bytes'],
                      raw_run_id=manifest['run_id'], ingested_at=manifest['ingest_time'])
        spark = timed('spark_startup', C.get_spark, 'checkpoint6-pipeline')
        record['environment'] = C.environment(spark)
        built = timed('build', P.build, spark, bronze, dim_path, cfg, storage, run_id, cfg['persist_classified'])
        summary = built['summary']
        record.update(rows_in=summary['input'], rows_accepted=summary['accepted'], rows_rejected=summary['rejected'],
                      gold_rows=summary['gold_rows'], total_amount=str(summary['total_amount']),
                      fraud_count=summary['fraud_count'], fraud_amount=str(summary['fraud_amount']),
                      silver_disk=summary['silver_disk'], gold_disk=summary['gold_disk'],
                      output=C.rel(built['dir']))
        record['rejects_by_reason'] = {r[0]: r[1] for r in built['rejects'].groupBy('reject_reason').count().collect()}
        record.update(timed('fingerprint', fingerprint, built))
        answers = timed('serving', serve, spark, cfg, built, dim_path)
        evidence = C.ROOT / cfg['evidence_root'] / run_id

        def finish():
            for name, value in answers.items():
                C.save(evidence / f'serving_{name}.json', {'run_id': run_id, **value})
            C.save(evidence / 'quality.json', {'run_id': run_id, 'checks_total': len(P.CHECKS), 'checks': P.CHECKS})
            publish(storage / 'latest.json', {
                'build_id': run_id, 'dir': C.rel(built['dir']), 'raw_run_id': manifest['run_id'],
                'snapshot_sha256': manifest['sha256'], 'evidence': C.rel(evidence), 'published_at': now().isoformat()})
        timed('publish', finish)
        record.update(status='SUCCESS', evidence=C.rel(evidence))
    except Exception as error:  # mọi lỗi đều phải vào log và trả exit 1
        traceback.print_exc()
        lines = [line.strip() for line in str(error).splitlines() if line.strip()]
        cause = [line for line in lines if 'Malformed' in line or 'MALFORMED' in line]
        record.update(failed_stage=stage, error=f'{type(error).__name__}: {(cause or lines or [""])[0][:300]}')
    finally:
        if spark:
            spark.stop()
    record.update(checks_passed=sum(c['status'] == 'PASS' for c in P.CHECKS), finished_at=now().isoformat(),
                  runtime_sec=round(perf_counter() - clock, 3))
    if record['status'] == 'SUCCESS':
        C.save(evidence / 'run.json', record)
    log_dir.mkdir(parents=True, exist_ok=True)
    with (log_dir / RUNS).open('a', encoding='utf-8') as file:
        file.write(json.dumps(record, ensure_ascii=False, default=str) + '\n')
    return record


def status(config_path, log_dir):
    """Monitoring tối thiểu cho batch: trạng thái, runtime, số dòng lỗi, độ mới của dữ liệu đang phục vụ."""
    path = log_dir / RUNS
    runs = [json.loads(line) for line in path.read_text(encoding='utf-8').splitlines()] if path.is_file() else []
    print(f'{"run_id":<27}{"status":<9}{"giây":>8}{"dòng vào":>11}{"bị loại":>9}  lỗi')
    for r in runs[-10:]:
        error = f'{r["failed_stage"]}: {r["error"][:70]}' if 'error' in r else ''
        print(f'{r["run_id"]:<27}{r["status"]:<9}{r["runtime_sec"]:>8.1f}{r.get("rows_in", "-"):>11}'
              f'{r.get("rows_rejected", "-"):>9}  {error}')
    good = [r['runtime_sec'] for r in runs if r['status'] == 'SUCCESS']
    print(f'\nThành công {len(good)}/{len(runs)}' + (f', runtime median {median(good):.1f} s' if good else ''))
    pointer = C.ROOT / read_config(C.ROOT / config_path)['storage_root'] / 'latest.json'
    if pointer.is_file():
        latest = C.load(pointer)
        if 'published_at' in latest:
            age = (now() - datetime.fromisoformat(latest['published_at'])).total_seconds() / 3600
            print(f'Đang phục vụ: {latest["build_id"]}, công bố cách đây {age:.1f} giờ')


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--config', default='config/pipeline.json')
    parser.add_argument('--log-dir', default='logs', help='Nơi ghi log ingest và pipeline_runs.jsonl.')
    parser.add_argument('--status', action='store_true', help='Chỉ xem trạng thái, không chạy.')
    args = parser.parse_args()
    log_dir = C.ROOT / args.log_dir
    if args.status:
        return status(args.config, log_dir)
    record = run(Path(args.config).as_posix(), log_dir)
    print('\nRUN ' + json.dumps({k: record.get(k) for k in (
        'run_id', 'status', 'failed_stage', 'error', 'ingest_status', 'rows_in', 'rows_accepted', 'rows_rejected',
        'gold_rows', 'total_amount', 'fraud_count', 'runtime_sec', 'output')}, ensure_ascii=False))
    return int(record['status'] != 'SUCCESS')


if __name__ == '__main__':
    sys.exit(main())
