"""Chạy toàn bộ Checkpoint 5 bằng một lệnh và lưu log thật của từng bước.

    python src/run_checkpoint5.py

Thứ tự: verify Bronze -> test dữ liệu bẩn -> build 2 lần + quality -> benchmark -> demo serving.
Bước nào lỗi thì dừng. Log: evidence/checkpoint5/_logs/. Cần Bronze đã ingest (src/ingest_paysim.py).
"""
import os
import subprocess
import sys

import storage_common as C

STEPS = [('01_verify_bronze', ['src/verify_manifest.py']),
         ('02_test_storage', ['tests/test_storage.py']),
         ('03_storage_pipeline', ['src/storage_pipeline.py']),
         ('04_benchmark', ['src/storage_benchmark.py']),
         ('05_serve_day_17', ['src/serve.py', '--day', '17']),
         ('06_serve_top_days', ['src/serve.py', '--top-days'])]


def main():
    """Chạy từng bước, vừa in ra màn hình vừa ghi log."""
    logs = C.EVIDENCE / '_logs'
    logs.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ, PYTHONUTF8='1', PYTHONUNBUFFERED='1')
    for name, command in STEPS:
        print(f'\n##### {name}: python {" ".join(command)}', flush=True)
        with (logs / f'{name}.txt').open('w', encoding='utf-8') as log:
            log.write(f'$ python {" ".join(command)}\n')
            process = subprocess.Popen([sys.executable, *command], cwd=C.ROOT, env=env, stdout=subprocess.PIPE,
                                       stderr=subprocess.STDOUT, text=True, encoding='utf-8', errors='replace')
            for line in process.stdout:
                print(line, end='', flush=True)
                log.write(line)
            code = process.wait()
            log.write(f'exit code: {code}\n')
        if code:
            raise SystemExit(f'DỪNG: {name} lỗi (exit {code})')
    print(f'\nCHECKPOINT 5: mọi bước PASS. Log: {C.rel(logs)}')


if __name__ == '__main__':
    main()
