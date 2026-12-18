"""Checkpoint 6: đo cả pipeline end-to-end, trước và sau khi giữ lại bảng đã phân loại (persist_classified).

    python src/pipeline_benchmark.py [--runs 5]

Thay đổi duy nhất: baseline đọc và phân loại CSV hai lần (một lần ghi Silver, một lần ghi rejects); optimized
persist bảng đã phân loại nên chỉ làm một lần. Mỗi lần đo là một tiến trình run_pipeline.py mới trên toàn bộ
PaySim, gồm mọi quality gate. Một warm-up mỗi bên bị loại, sau đó chạy xen kẽ và đảo thứ tự từng vòng.
Không loại lần đo nào. Nơi ghi: output/cp6_bench/ (build được xóa sau khi lấy số đo, không đụng output/storage).
"""
import argparse
import csv
from datetime import datetime, timezone
import os
import shutil
from statistics import median
import subprocess
import sys
import json

import storage_common as C

LOGICAL = ['snapshot_sha256', 'rows_in', 'rows_accepted', 'rows_rejected', 'gold_rows', 'total_amount',
           'fraud_count', 'fraud_amount', 'gold_sha256', 'silver_hash_sum']


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--runs', type=int, default=5, help='Số lần đo mỗi bên, ít nhất 3.')
    args = parser.parse_args()
    if args.runs < 3:
        parser.error('Đề yêu cầu ít nhất 3 lần đo mỗi cấu hình')
    session = 'bench_' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    box, evidence = C.ROOT / 'output' / 'cp6_bench' / session, C.ROOT / 'evidence' / 'checkpoint6' / session
    evidence.mkdir(parents=True)
    base = C.load(C.ROOT / 'config' / 'pipeline.json')
    for variant in ('baseline', 'optimized'):
        C.save(box / f'{variant}.json', {
            **base, 'persist_classified': variant == 'optimized', 'storage_root': C.rel(box / 'storage'),
            'metadata_dir': C.rel(box / 'metadata'), 'evidence_root': C.rel(box / 'runs')})

    rows, reference = [], None
    for number in range(args.runs + 1):  # 0 = warm-up
        pair = ('baseline', 'optimized') if number % 2 else ('optimized', 'baseline')
        for order, variant in enumerate(pair, 1):
            result = subprocess.run(
                [sys.executable, 'src/run_pipeline.py', '--config', C.rel(box / f'{variant}.json'),
                 '--log-dir', C.rel(box / 'logs')], cwd=C.ROOT, env=dict(os.environ, PYTHONUTF8='1'),
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, encoding='utf-8', errors='replace')
            run = json.loads((box / 'logs' / 'pipeline_runs.jsonl').read_text(encoding='utf-8').splitlines()[-1])
            logical = {k: run.get(k) for k in LOGICAL}
            if run['status'] == 'SUCCESS':
                reference = reference or logical
                shutil.rmtree(C.ROOT / run['output'])
            rows.append({'variant': variant, 'kind': 'measured' if number else 'warmup', 'round': number,
                         'order_in_round': order, 'run_id': run['run_id'], 'elapsed_seconds': run['runtime_sec'],
                         'build_seconds': run['stages_sec'].get('build'), 'status': run['status'],
                         'correctness': 'PASS' if logical == reference else 'FAIL'})
            print(rows[-1], flush=True)
            if result.returncode:
                print(result.stdout[-3000:])
    shutil.copyfile(box / 'logs' / 'pipeline_runs.jsonl', evidence / 'pipeline_runs.jsonl')

    good = run['status'] == 'SUCCESS' and all(r['status'] == 'SUCCESS' and r['correctness'] == 'PASS' for r in rows)
    env = run.get('environment', {})
    with (evidence / 'benchmark.csv').open('w', encoding='utf-8', newline='') as file:
        writer = csv.writer(file)
        writer.writerow(['variant', 'run_id', 'input_snapshot', 'scope', 'environment', 'warmup_cache_policy',
                         'elapsed_seconds', 'build_seconds', 'status', 'correctness', 'evidence', 'kind', 'round',
                         'order_in_round'])
        for r in rows:
            writer.writerow([
                r['variant'], r['run_id'], base['expected_sha256'][:12], 'run_pipeline.py: ingest đến publish',
                f'Spark {env.get("spark")} {env.get("master")}; {env.get("logical_cpus")} CPU; driver '
                f'{env.get("driver_memory")}', '1 warm-up bị loại; tiến trình mới mỗi lần; OS cache ấm',
                r['elapsed_seconds'], r['build_seconds'], r['status'], r['correctness'],
                f'{C.rel(evidence)}/pipeline_runs.jsonl', r['kind'], r['round'], r['order_in_round']])
    summary = {'session': session, 'runs_per_variant': args.runs, 'correctness': 'PASS' if good else 'FAIL',
               'reference': reference, 'code_sha256': run['code_sha256'], 'environment': env}
    if good:
        for column in ('elapsed_seconds', 'build_seconds'):
            item = summary[column] = {}
            for variant in ('baseline', 'optimized'):
                times = [r[column] for r in rows if r['variant'] == variant and r['kind'] == 'measured']
                item[variant] = {'median': median(times), 'min': min(times), 'max': max(times), 'runs': times}
            item['speedup'] = round(item['baseline']['median'] / item['optimized']['median'], 3)
            item['ranges_overlap'] = item['optimized']['max'] >= item['baseline']['min']
            print(column, item)
    C.save(evidence / 'summary.json', summary)
    print('->', C.rel(evidence), '| correctness', summary['correctness'])
    return int(not good)


if __name__ == '__main__':
    sys.exit(main())
