"""Số liệu dùng chung cho slide và báo cáo Checkpoint 7. Đọc từ evidence, không gõ tay.

Nguồn: lần chạy PaySim đầy đủ đầu tiên và phiên test đủ 8 ca của Checkpoint 7, các phiên benchmark CP4–CP6.
"""
from collections import defaultdict
import csv
from decimal import Decimal
import json

from build_checkpoint5_pptx import ROOT, load, vn  # noqa: F401

EV7 = ROOT / 'evidence' / 'checkpoint7'
EV6 = ROOT / 'evidence' / 'checkpoint6'
TITLE = 'Phát hiện gian lận tài chính trên dữ liệu PaySim'
REPO, TAG = 'github.com/huonghoang211105/BIGDATA_NHOM_3', 'checkpoint-7'
BENCH_MAIN = 'bench_20261218T010146Z'  # phiên 5 vòng của CP6


def rows(path):
    with path.open(encoding='utf-8-sig', newline='') as file:
        return list(csv.DictReader(file))


def collect():
    run_dir = sorted((EV7 / 'runs').iterdir())[0]
    run = load(run_dir / 'run.json')
    log = [json.loads(line) for line in (ROOT / 'logs' / 'pipeline_runs.jsonl').read_text(encoding='utf-8').splitlines()]
    confirm = [p for p in sorted(EV6.glob('bench_*')) if p.name > BENCH_MAIN]
    storage = load(sorted((ROOT / 'evidence' / 'checkpoint5').glob('bench_*'))[-1] / 'summary.json')
    days, types = defaultdict(lambda: [0, 0, Decimal(0)]), defaultdict(lambda: [0, 0, Decimal(0)])
    for r in rows(next((ROOT / 'evidence' / 'checkpoint5').glob('2*/gold_daily_type.csv'))):
        for group, key in ((days, int(r['day_index'])), (types, r['type_name_vi'])):
            group[key][0] += int(r['txn_count'])
            group[key][1] += int(r['fraud_count'])
            group[key][2] += Decimal(r['fraud_amount'])
    assert sum(v[1] for v in days.values()) == run['fraud_count']  # Gold CP5 và lần chạy CP7 cùng số
    return {
        'run': run, 'run_dir': run_dir, 'quality': load(run_dir / 'quality.json'),
        'risk': load(run_dir / 'serving_risk_by_type.json')['rows'],
        'top': load(run_dir / 'serving_top_fraud_days.json')['rows'],
        'tests': rows(ROOT / 'reports' / 'test-results-checkpoint7.csv'), 'log': log, 'storage': storage,
        'bench': load(EV6 / BENCH_MAIN / 'summary.json'),
        'confirm': load(confirm[-1] / 'summary.json') if confirm else None,
        'confirm_dir': confirm[-1] if confirm else None, 'days': dict(days), 'types': dict(types),
        'members': load(ROOT / 'reports' / 'thanh_vien.json')['members']}


def member_line(members, key='name'):
    return ', '.join(m[key] + (f' ({m["mssv"]})' if m['mssv'] else '') for m in members)
