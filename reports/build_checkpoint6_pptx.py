"""Điền 6 slide Checkpoint 6 từ template của môn. Số đo của CP6 đọc từ evidence, không gõ tay.

    python reports/build_checkpoint6_pptx.py      # cần: pip install python-pptx
    -> reports/BigData_DoAn6_Checkpoint6_Report_Nhom3.pptx
"""
import csv
import json

from pptx import Presentation
from pptx.enum.shapes import MSO_SHAPE
from pptx.enum.text import MSO_ANCHOR, PP_ALIGN
from pptx.util import Inches

from build_checkpoint5_pptx import BROWN, GREY, ROOT, TEAL, WHITE, box, load, table, vn, write

EVIDENCE = ROOT / 'evidence' / 'checkpoint6'
TEMPLATE = ROOT / 'reports' / 'BigData_DoAn6_Checkpoint6_Report_Template.pptx'
OUT = ROOT / 'reports' / 'BigData_DoAn6_Checkpoint6_Report_Nhom3.pptx'


def prepare(slide, subtitle, notes, rows, top=2.5, bottom=6.9, x=0.65, width=12.0, label=2.0, size=15):
    """Điền các thẻ hàng của template, chia đều chiều cao. rows: (tiêu đề, [đoạn]); None = bỏ thẻ đó."""
    shapes = list(slide.shapes)
    write(shapes[3].text_frame, [subtitle], size=15, color=GREY)
    slide.notes_slide.notes_text_frame.text = notes.strip()
    cards = [shapes[i:i + 3] for i in range(6, len(shapes), 3)]
    for card, row in zip(cards, rows):
        if row is None:
            for shape in card:
                shape._element.getparent().remove(shape._element)
    used = [(card, row) for card, row in zip(cards, rows) if row]
    step = (bottom - top + 0.1) / len(used)
    for i, ((back, title, body), (name, text)) in enumerate(used):
        places = ((back, x, width), (title, x + 0.15, label), (body, x + 0.2 + label, width - label - 0.35))
        for shape, left, wide in places:
            shape.left, shape.top, shape.width, shape.height = (
                Inches(v) for v in (left, top + i * step, wide, step - 0.1))
        write(title.text_frame, [(name, '')], size=size + 1, space=0)
        write(body.text_frame, text, size=size, space=3)
        for shape in (title, body):
            shape.text_frame.vertical_anchor = MSO_ANCHOR.MIDDLE


def solid(shape, color):
    shape.fill.solid()
    shape.fill.fore_color.rgb = color
    shape.line.fill.background()
    shape.shadow.inherit = False


def main():
    run_dir = sorted((EVIDENCE / 'runs').iterdir())[0]
    run, quality = load(run_dir / 'run.json'), load(run_dir / 'quality.json')
    risk = load(run_dir / 'serving_risk_by_type.json')['rows']
    bench_dir = EVIDENCE / 'bench_20261218T010146Z'  # phiên của CP6; phiên sau là đo lại cho CP7
    bench = load(bench_dir / 'summary.json')
    with (ROOT / 'reports' / 'test-results.csv').open(encoding='utf-8', newline='') as file:
        tests = list(csv.DictReader(file))
    log = [json.loads(line) for line in
           (ROOT / 'logs' / 'pipeline_runs.jsonl').read_text(encoding='utf-8').splitlines()]
    total, build = bench['elapsed_seconds'], bench['build_seconds']
    env, rows_in = bench['environment'], vn(run['rows_in'])
    passed = sum(t['status'] == 'PASS' for t in tests)
    prs = Presentation(TEMPLATE)
    s = list(prs.slides)

    # 1. Kiến trúc
    prepare(s[0], 'Nhóm 3: Hương, Hằng My, Dương, Dũng  |  Phát hiện gian lận tài chính trên PaySim  |  '
            f'Code {run["code_sha256"][:12]}', """
Nói: Một lệnh run_pipeline.py chạy hết năm bước. Mỗi mũi tên có điều kiện kiểm. Nếu một kiểm tra sai thì dừng, latest.json không đổi, người dùng vẫn thấy kết quả đúng trước đó.

Hỏi: Đề tài ghi thời gian thực, sao lại là batch?
Đáp: Phần đã làm là batch. Câu hỏi nghiệp vụ hiện tại là thống kê theo ngày trên một file tĩnh. Kafka chưa triển khai, nhóm ghi rõ trong issue log I03.
Hỏi: Mất gì khi chọn batch?
Đáp: Không báo được gian lận ngay lúc giao dịch phát sinh.
""", [None, None,
      ('Lựa chọn', [('Batch. ', 'Câu hỏi theo ngày, dữ liệu là file tĩnh. Dễ tái lập, chạy lại ra kết quả giống hệt.'),
                    ('Đánh đổi: ', 'không báo được gian lận ngay khi giao dịch phát sinh.')]),
      ('Giới hạn', ['Chưa có streaming hay Kafka. Chạy local một máy, một tiến trình ghi.',
                    'Thống kê gian lận đã gắn nhãn, chưa dự đoán giao dịch mới.'])], top=5.0)
    flow = [('Nguồn', ['PaySim CSV', f'{vn(run["input_bytes"] / 1e6, 1)} MB']),
            ('Ingest', ['Bronze + manifest', 'kiểm SHA-256, 11 cột']),
            ('Process', ['Spark, FAILFAST', '7 quy tắc, lỗi → rejects']),
            ('Store', ['Silver theo ngày', f'Gold: {run["gold_rows"]} dòng']),
            ('Serve', ['Spark SQL: serve.py', 'chuyên viên rủi ro'])]
    for i, (name, text) in enumerate(flow):
        x = 0.65 + i * 2.45
        head = s[0].shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(x), Inches(2.5), Inches(2.2), Inches(0.5))
        solid(head, BROWN if i == 0 else TEAL)
        write(head.text_frame, [name], size=16, color=WHITE, space=0)
        head.text_frame.paragraphs[0].alignment = PP_ALIGN.CENTER
        head.text_frame.paragraphs[0].runs[0].font.bold = True
        box(s[0], x - 0.05, 3.05, 2.35, 0.75, text, size=13, space=0)
        if i < 4:
            solid(s[0].shapes.add_shape(MSO_SHAPE.RIGHT_ARROW, Inches(x + 2.23), Inches(2.64), Inches(0.19),
                                        Inches(0.22)), GREY)
    box(s[0], 0.6, 3.95, 12.1, 0.85, [
        ('Quality gate trước khi công bố: ', f'{quality["checks_total"]} kiểm tra PASS thì latest.json trỏ sang bản mới.'),
        ('Có lỗi: ', 'exit 1, ghi log FAILED, latest.json giữ nguyên bản đúng trước đó.')], size=15, space=3)

    # 2. End-to-end
    prepare(s[1], 'Một lệnh từ nguồn đến serving, trên toàn bộ PaySim', """
Demo: python src/run_pipeline.py --config config/pipeline.fixture.json (20 đến 30 giây)
Demo: python src/serve.py --day 17
Nói: Ngày 17, toàn bộ gian lận nằm ở chuyển tiền và rút tiền, mỗi loại 160 vụ. Người kiểm tra nên tập trung vào hai loại này.

Hỏi: 0 dòng bị loại, vậy quy tắc có chạy thật không?
Đáp: Có. Fixture có 9 dòng lỗi, cả 9 bị loại đúng lý do, xem test T02.
""", [('Run', ['python src/run_pipeline.py', 'config/pipeline.json', run['run_id']]),
      ('Input', [f'{rows_in} dòng, {vn(run["input_bytes"] / 1e6, 1)} MB', f'SHA-256 {run["snapshot_sha256"][:12]}…']),
      ('Output', [f'Nhận {vn(run["rows_accepted"])}, loại {run["rows_rejected"]}; Gold {run["gold_rows"]} dòng',
                  f'{vn(run["fraud_count"])} gian lận, {vn(float(run["fraud_amount"]) / 1e9, 2)} tỷ']),
      ('Evidence', ['evidence/checkpoint6/runs/', run_dir.name])], width=6.1, label=1.2, size=14)
    box(s[1], 6.95, 2.45, 5.7, 0.75, [('Ngày 17, loại giao dịch nào gây thiệt hại gian lận lớn nhất?', '')], size=15)
    table(s[1], 7.0, 3.2, [1.45, 1.25, 1.05, 1.85], [['Loại', 'Giao dịch', 'Gian lận', 'Tiền gian lận']] +
          [[r['type_name_vi'], vn(r['txn_count']), vn(r['fraud_count']), vn(r['fraud_amount'])] for r in risk],
          row_height=0.42, size=13, bold_rows=(1,))
    box(s[1], 6.95, 5.85, 5.7, 1.0, [
        ('Trả lời: ', f'{risk[0]["type_name_vi"].lower()}; {risk[1]["type_name_vi"].lower()} gần bằng.'),
        'Kết quả thật của truy vấn ngày 17, đơn vị tiền PaySim.'], size=14, space=4)

    # 3. Tests
    prepare(s[2], f'{passed}/{len(tests)} PASS, không có FAIL hay BLOCKED. T01–T06 dùng fixture 17 dòng có kết quả tính tay', """
Nói: Test gọi đúng lệnh mà người dùng chạy. T05 là phần quan trọng nhất: lỗi lệch tổng xảy ra sau khi Gold đã ghi xong, nhưng bản đang phục vụ không đổi một byte nào.

Hỏi: T03 có phải tự so với chính mình không?
Đáp: Không. Fixture được tính tay. Với PaySim thật, nhóm tính lại 152 nhóm từ file CSV bằng Python thuần, không dùng Spark.
Hỏi: Test có làm hỏng dữ liệu thật không?
Đáp: Không. Mọi lỗi được tạo trong output/cp6_tests, mỗi phiên một thư mục riêng.
""", [None, None, None,
      ('Evidence', [f'reports/test-results.csv; log: {tests[0]["evidence"].split(";")[0].rsplit("/", 1)[0]}/'])],
            top=6.4, label=1.3, size=13)
    status = {t['test_id']: t['status'] for t in tests}
    lines = [('T01', 'Happy path', 'Gold và 2 truy vấn bằng kết quả tính tay'),
             ('T02', 'Quality', '9/9 dòng lỗi bị loại đúng lý do; sai kiểu dữ liệu thì job dừng'),
             ('T03', 'Reconciliation', '17 = 8 + 9; tổng tiền Silver = Gold = 2.851,10'),
             ('T04', 'Rerun', 'Không nhân đôi raw; Silver, Gold, rejects giống hệt'),
             ('T05', 'Fault', '4/4 lỗi: exit 1, log rõ; bản đang phục vụ không đổi'),
             ('T06', 'Recovery', 'Khôi phục, chạy lại giống hệt T01; manifest từ máy khác tự trỏ lại đúng'),
             ('T03-full', 'PaySim thật', '152 nhóm × 4 KPI khớp bản tính lại không dùng Spark'),
             ('T04-full', 'PaySim thật', f'2 lần chạy {rows_in} dòng giống hệt')]
    table(s[2], 0.65, 2.45, [1.2, 1.9, 7.8, 1.1], [['ID', 'Test', 'Thực đo', 'Kết quả']] +
          [[*line, status[line[0]]] for line in lines], row_height=0.42, size=14, left=(0, 1, 2))

    # 4. Benchmark
    base, opt = total['baseline'], total['optimized']
    build_speedup = build['baseline']['median'] / build['optimized']['median']
    slow = max(r['runtime_sec'] for r in log)
    prepare(s[3], 'Đo từ ingest đến publish, toàn bộ PaySim. Thay đổi duy nhất: phân loại CSV một lần thay vì hai', f"""
Nói thẳng: lợi ích nhỏ, {vn(total['speedup'], 2)} lần. Bản mới nhanh hơn ở cả 5 vòng nhưng khoảng min–max chồng nhau. Nhóm giữ lại vì kết quả không đổi và code thêm rất ít.

Hỏi: Vì sao tiết kiệm ít vậy?
Đáp: Chỉ bỏ được một lượt đọc và phân loại CSV. Phần ghi Silver, kiểm tra và khởi động Spark vẫn phải làm. Nhóm chưa đo riêng từng phần.
Hỏi: Runtime có ổn định không?
Đáp: Không hẳn. Sau benchmark có lần chạy mất {vn(slow, 1)} giây, chưa rõ nguyên nhân, đang theo dõi ở I04. Vì vậy chỉ so các lần đo xen kẽ trong cùng phiên.
Kết quả CP4 và CP5 đo phạm vi khác, không cộng dồn với số này.
""", [('Điều kiện', [f'Spark {env["spark"]} {env["master"]}, {env["logical_cpus"]} CPU, driver {env["driver_memory"]}',
                     f'1 warm-up bị loại, {bench["runs_per_variant"]} lần đo xen kẽ, OS cache ấm']),
      ('Kết quả', [('Speedup ', f'{vn(total["speedup"], 2)}×; riêng build {vn(build_speedup, 2)}×. KEEP'),
                   'Min–max chồng nhau; output giống hệt']),
      ('Monitoring', ['Mỗi run một dòng log: giây từng bước, số dòng, lỗi',
                      f'Có run mất {vn(slow, 1)} s, chưa rõ lý do (I04)']),
      ('Evidence', ['reports/benchmark-checkpoint6.csv', 'logs/pipeline_runs.jsonl'])],
            x=5.75, width=6.9, label=1.4, size=14)
    table(s[3], 0.65, 2.5, [1.3, 1.65, 1.75], [['Vòng', 'Baseline (s)', 'Optimized (s)']] +
          [[i + 1, vn(b, 3), vn(o, 3)] for i, (b, o) in enumerate(zip(base['runs'], opt['runs']))] +
          [['Median', vn(base['median'], 3), vn(opt['median'], 3)]],
          row_height=0.45, size=14, bold_rows=(len(base['runs']) + 1,))
    box(s[3], 0.6, 5.85, 4.9, 1.0, [
        ('Kết quả trước, phạm vi khác: ', 'CP4 kiểm trùng 1,14×; CP5 truy vấn 1 ngày, CSV → Parquet 5,47×.')], size=13)

    # 5. Readiness
    prepare(s[4], 'Chạy thông, test đạt, không có P0. Còn 1 việc P1 trước khi gọi là READY', """
Nói: Nhóm tự đánh giá CONDITIONAL. Còn một việc: thống nhất cách gọi "thời gian thực" với giảng viên. Việc này không chặn demo.

Hỏi: Làm sao biết evidence đúng với code nộp?
Đáp: Mỗi run ghi code_sha256. Tính lại trên commit nộp bằng lệnh ở README mục 10.4 rồi so.
Phân công là đề xuất theo vai trò trong README, nhóm cần xác nhận.
""", [('Status', [('CONDITIONAL. ', f'{passed}/{len(tests)} test PASS, chạy end-to-end trên {rows_in} dòng.')]),
      ('Risk', [('P1: ', 'tên đề tài ghi "thời gian thực" nhưng hệ thống là batch (I03).'),
                ('P2: ', 'runtime dao động 41–95 s trên cùng máy, chưa rõ nguyên nhân (I04).')]),
      ('Handover', ['github.com/huonghoang211105/BIGDATA_NHOM_3, README mục 10.',
                    'Máy thứ hai: test 6/6 PASS, PaySim đầy đủ chạy xong, kết quả trùng.']),
      ('Next action', ['Hỏi giảng viên về I03 (Hương). Chạy thử demo trên máy dự phòng (Dương). Trước B15.']),
      ('Final demo', ['Chạy fixture, hỏi ngày 17, xem --status. Dự phòng: log ghi sẵn, nói rõ không phải live.'])])

    # 6. Next action
    prepare(s[5], 'Phân công đề xuất theo vai trò, nhóm xác nhận và điền ngày', """
Chốt với giảng viên: cách gọi "thời gian thực" trong tên đề tài, và ngày hoàn thành từng việc.
Mỗi thành viên cần tự chạy được ba lệnh demo.
""", [('Việc 1 (P1)', [('Hương, trước B15: ', 'thống nhất với giảng viên cách gọi "thời gian thực" (I03).'),
                       ('Dương, trước B15: ', 'chạy thử trọn demo trên máy thứ hai để làm máy dự phòng.')]),
      ('Việc 2', [('Dũng, trước B15: ', 'tìm nguyên nhân runtime dao động (I04), chạy lại test --full.'),
                  ('Hằng My, trước B15: ', 'rà quy tắc chất lượng, chuẩn bị hỏi đáp về khóa và rejects.')]),
      ('Demo cuối kỳ', ['1. run_pipeline.py với fixture   2. serve.py --day 17   3. --status   4. giải thích T05',
                        'Dự phòng: log trong evidence/checkpoint6/tests/.']),
      ('Commit cuối', ['Chốt sau khi test --full đạt 8/8. Một thành viên khác người viết kiểm tra chéo.'])])
    prs.save(OUT)
    print('->', OUT.relative_to(ROOT).as_posix(), '|', run_dir.name, '|', bench_dir.name)


if __name__ == '__main__':
    main()
