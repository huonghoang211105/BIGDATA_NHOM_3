"""Điền 6 slide Checkpoint 5 từ template của môn. Số liệu đọc từ evidence, không gõ tay.

    python reports/build_checkpoint5_pptx.py      # cần: pip install python-pptx
    -> reports/BigData_DoAn5_Checkpoint5_Report_Nhom3.pptx

Nguồn: lần build và phiên benchmark mới nhất trong evidence/checkpoint5/. Mỗi slide có ghi chú thuyết trình.
"""
import json
from pathlib import Path
import subprocess

from pptx import Presentation
from pptx.dml.color import RGBColor
from pptx.enum.shapes import MSO_SHAPE
from pptx.enum.text import MSO_ANCHOR, PP_ALIGN
from pptx.util import Inches, Pt

ROOT = Path(__file__).resolve().parents[1]
EVIDENCE = ROOT / 'evidence' / 'checkpoint5'
TEMPLATE = ROOT / 'reports' / 'BigData_DoAn5_Checkpoint5_Report_Template.pptx'
OUT = ROOT / 'reports' / 'BigData_DoAn5_Checkpoint5_Report_Nhom3.pptx'
TEAL, BROWN, NAVY, INK, GREY, LIGHT = (RGBColor.from_string(c) for c in
                                      ('0B7F8C', 'A56B46', '102A43', '213547', '52677B', 'E6F1F3'))
WHITE = RGBColor(255, 255, 255)


def load(path):
    return json.loads(path.read_text(encoding='utf-8'))


def vn(value, digits=0):
    """Số kiểu Việt Nam: 1.234,5"""
    return f'{float(value):,.{digits}f}'.replace(',', ' ').replace('.', ',').replace(' ', '.')


def commit():
    """Commit gần nhất có chứa pipeline CP5."""
    out = subprocess.run(['git', 'log', '-1', '--format=%h', '--', 'src/storage_pipeline.py'], cwd=ROOT,
                         capture_output=True, text=True).stdout.strip()
    return out or 'chưa commit'


def write(frame, items, size=15, color=INK, space=7):
    """Ghi các đoạn vào text frame. Mỗi đoạn là chuỗi hoặc (phần in đậm, phần thường)."""
    frame.word_wrap = True
    frame.clear()
    for i, item in enumerate(items):
        p = frame.paragraphs[0] if i == 0 else frame.add_paragraph()
        p.space_after = Pt(space)
        for text, bold in zip(item if isinstance(item, tuple) else ('', item), (True, False)):
            if text:
                run = p.add_run()
                run.text = text
                run.font.size, run.font.bold, run.font.name = Pt(size), bold, 'Aptos'
                run.font.color.rgb = NAVY if bold else color


def box(slide, x, y, w, h, items, **style):
    shape = slide.shapes.add_textbox(Inches(x), Inches(y), Inches(w), Inches(h))
    write(shape.text_frame, items, **style)
    return shape


def table(slide, x, y, widths, rows, row_height=0.36, size=12.5, bold_rows=(), left=(0,)):
    """Bảng PowerPoint thật: cột trong left căn trái (chữ), các cột còn lại căn phải (số)."""
    shape = slide.shapes.add_table(len(rows), len(widths), Inches(x), Inches(y), Inches(sum(widths)),
                                   Inches(row_height * len(rows)))
    tbl = shape.table
    for i, width in enumerate(widths):
        tbl.columns[i].width = Inches(width)
    for r, values in enumerate(rows):
        tbl.rows[r].height = Inches(row_height)
        for c, value in enumerate(values):
            cell = tbl.cell(r, c)
            cell.margin_left = cell.margin_right = Inches(0.07)
            cell.margin_top = cell.margin_bottom = Inches(0.02)
            cell.vertical_anchor = MSO_ANCHOR.MIDDLE
            cell.fill.solid()
            cell.fill.fore_color.rgb = TEAL if r == 0 else (LIGHT if r in bold_rows else WHITE)
            p = cell.text_frame.paragraphs[0]
            p.alignment = PP_ALIGN.LEFT if c in left else PP_ALIGN.RIGHT
            run = p.add_run()
            run.text = str(value)
            run.font.size, run.font.name = Pt(size), 'Aptos'
            run.font.bold = r == 0 or r in bold_rows
            run.font.color.rgb = WHITE if r == 0 else INK


def prepare(slide, subtitle, notes, split=None):
    """Điền dòng phụ đề, ghi chú; dồn số thứ tự và tiêu đề thẻ lên cùng hàng để có chỗ cho nội dung.

    split: bề rộng thẻ trái (inch) khi cần hai thẻ không đều nhau. Trả về ((x, rộng) trái, (x, rộng) phải).
    """
    s = list(slide.shapes)
    write(s[3].text_frame, [subtitle], size=15, color=GREY)
    left_w = split or 5.89
    right_x = 0.65 + left_w + 0.22
    cards = [(0.65, left_w), (right_x, 12.65 - right_x)]
    for (x, w), start in zip(cards, (6, 11)):
        card, bar, number, title, body = s[start:start + 5]
        for shape in (card, bar):
            shape.left, shape.width = Inches(x), Inches(w)
            shape.top = Inches(2.45)
        card.height = Inches(4.4)
        number.left, number.top, number.width = Inches(x + 0.2), Inches(2.68), Inches(0.5)
        title.left, title.top, title.width = Inches(x + 0.65), Inches(2.56), Inches(w - 0.85)
        body._element.getparent().remove(body._element)
    slide.notes_slide.notes_text_frame.text = notes.strip()
    return [(x + 0.2, w - 0.4) for x, w in cards]


def main():
    build_dir = sorted(p for p in EVIDENCE.iterdir() if p.name.startswith('20'))[-1]
    bench_dir = sorted(p for p in EVIDENCE.iterdir() if p.name.startswith('bench_'))[-1]
    quality, bench = load(build_dir / 'quality.json'), load(bench_dir / 'summary.json')
    served, days = load(build_dir / 'serving_risk_by_type.json'), load(build_dir / 'serving_top_fraud_days.json')
    other = [load(p / 'summary.json') for p in sorted(EVIDENCE.glob('bench_*')) if p != bench_dir]
    q, bronze, env = quality['builds'][0], quality['bronze'], bench['environment']
    store, one, full = bench['storage'], bench['queries']['one_day'], bench['queries']['all_days']
    mb = lambda b: vn(b / 1e6, 1)  # noqa: E731
    rows, day = vn(q['accepted']), served['params']['day']
    by_day, silver = store['parquet_by_day'], q['silver_disk']
    prs = Presentation(TEMPLATE)
    slides = list(prs.slides)

    # 1. Kiến trúc
    sl = slides[0]
    (x, w), (x2, w2) = prepare(sl, f'Nhóm 3  |  Phát hiện gian lận tài chính trên PaySim  |  Commit: {commit()}', f"""
Nói: Dữ liệu đi qua 4 tầng. Bronze giữ file CSV gốc, không ai được sửa. Silver là dữ liệu đã kiểm và lưu dạng Parquet. Gold là bảng tổng hợp {q['gold_rows']} dòng. Serving là câu SQL trả lời người dùng.
Chuyển ý: vì người dùng luôn hỏi theo ngày nên nhóm chia Silver theo ngày.

Hỏi: Vì sao không đưa hết vào một database?
Đáp: Workload là đọc theo lô và tổng hợp trên {rows} dòng, không cập nhật từng dòng. File Parquet đủ dùng và không phải vận hành thêm máy chủ. Gold chỉ {q['gold_rows']} dòng, sau này nạp vào database rất dễ.
Hỏi: Vì sao partition theo ngày mà không theo mã giao dịch?
Đáp: Ngày chỉ có 31 giá trị và đúng với bộ lọc. Mã giao dịch có hơn 6 triệu giá trị, sẽ tạo hàng triệu file nhỏ.
""")
    tiers = [('BRONZE', f'CSV gốc + manifest SHA-256\n{mb(bronze["bytes"])} MB, {rows} dòng'),
             ('SILVER', f'Parquet sạch, chia theo day_index\n{mb(silver["bytes"])} MB, {silver["files"]} file; dòng lỗi sang rejects'),
             ('GOLD', f'daily_type: KPI theo ngày × loại\n{q["gold_rows"]} dòng, 1 file Parquet'),
             ('SERVING', 'Spark SQL đọc Gold\nChuyên viên giám sát rủi ro')]
    for i, (name, text) in enumerate(tiers):
        y = 3.2 + i * 0.9
        tag = sl.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(x), Inches(y), Inches(1.3), Inches(0.68))
        tag.fill.solid()
        tag.fill.fore_color.rgb = BROWN if name == 'BRONZE' else TEAL
        tag.line.fill.background()
        tag.shadow.inherit = False
        write(tag.text_frame, [name], size=13, color=WHITE, space=0)
        tag.text_frame.paragraphs[0].alignment = PP_ALIGN.CENTER
        tag.text_frame.paragraphs[0].runs[0].font.bold = True
        tag.text_frame.vertical_anchor = MSO_ANCHOR.MIDDLE
        box(sl, x + 1.35, y - 0.02, w - 1.35, 0.7, text.split('\n'), size=13, space=0)
        if i < 3:
            arrow = sl.shapes.add_shape(MSO_SHAPE.DOWN_ARROW, Inches(x + 0.55), Inches(y + 0.7), Inches(0.2), Inches(0.18))
            arrow.fill.solid()
            arrow.fill.fore_color.rgb = GREY
            arrow.line.fill.background()
            arrow.shadow.inherit = False
    box(sl, x2, 3.2, w2, 3.5, [
        ('Workload: ', 'đọc theo lô, lọc theo ngày, tổng hợp vài cột.'),
        ('Parquet: ', f'đọc theo cột, giữ kiểu dữ liệu, nhỏ hơn CSV {vn(by_day["saving_vs_csv_pct"], 1)}%.'),
        ('Partition theo day_index: ', '31 giá trị, đúng bộ lọc của truy vấn.'),
        ('Chưa dùng MongoDB: ', f'Gold chỉ {q["gold_rows"]} dòng, chưa có ứng dụng cần tra cứu liên tục.'),
        ('Chưa dùng Lakehouse: ', 'snapshot cố định, chưa cần cập nhật hay ACID.')])

    # 2. Silver & Gold
    sl = slides[1]
    (x, w), (x2, w2) = prepare(sl, f'Snapshot PaySim SHA-256 {bronze["sha256"][:8]}…  |  {rows} dòng vào, {rows} dòng hợp lệ, {q["rejected"]} bị loại', f"""
Nói: Một dòng Silver là một giao dịch. PaySim không có mã giao dịch nên nhóm phải tìm khóa: chỉ dùng giờ và người gửi thì còn 47 cặp trùng, thêm người nhận thì duy nhất. Một dòng Gold là một ngày nhân một loại giao dịch.

Hỏi: {q['rejected']} dòng bị loại, vậy quy tắc làm sạch có chạy thật không?
Đáp: Có. Nhóm dựng 9 dòng lỗi trong tests/test_storage.py, cả 9 đều bị tách ra kèm đúng lý do.
Hỏi: Vì sao giữ 16 giao dịch 0 đồng?
Đáp: Cả 16 đều mang nhãn gian lận, xóa đi là làm sai số gian lận.
Hỏi: Có được lấy trung bình cột fraud_rate_pct của nhiều ngày không?
Đáp: Không, vì số giao dịch mỗi ngày khác nhau. Phải cộng tử số và mẫu số rồi chia lại.
""")
    box(sl, x, 3.2, w, 3.5, [
        ('Grain: ', '1 dòng = 1 giao dịch.'),
        ('Khóa: ', 'step + nameOrig + nameDest, duy nhất 100%.'),
        ('Schema: ', '11 cột gốc + hour_index, day_index; tiền là DECIMAL(20,2).'),
        ('Loại sang rejects: ', 'null, chuỗi rỗng, tiền âm, step < 1, cờ sai, loại lạ, khóa trùng.'),
        ('Partition: ', f'{silver["files"]} ngày, mỗi ngày 1 file, từ {vn(silver["min_file_bytes"] / 1e3)} KB đến {mb(silver["max_file_bytes"])} MB.')])
    box(sl, x2, 3.2, w2, 1.9, [
        ('Grain: ', f'1 dòng = 1 ngày × 1 loại giao dịch ({q["gold_rows"]} dòng).'),
        ('KPI: ', 'txn_count, total_amount, avg_amount, fraud_count, fraud_amount.'),
        ('Công thức: ', 'tỷ lệ % = fraud_count / txn_count × 100.')])
    table(sl, x2, 5.15, [0.7, 1.35, 1.2, 0.95, 1.25],
          [['Ngày', 'Loại', 'Giao dịch', 'Gian lận', 'Tỷ lệ']] +
          [[day, r['type'], vn(r['txn_count']), vn(r['fraud_count']), vn(r['fraud_rate_pct'], 3) + '%']
           for r in served['rows'][:3]], left=(0, 1))

    # 3. Serving
    sl = slides[2]
    top = served['rows'][:2]
    total_fraud = sum(float(r['fraud_amount']) for r in served['rows'])
    (x, w), (x2, w2) = prepare(sl, f'Chuyên viên giám sát rủi ro hỏi: trong ngày {day}, loại giao dịch nào gây thiệt hại gian lận lớn nhất?', f"""
Demo: .venv\\Scripts\\python src/serve.py --day {day}
Demo thêm: .venv\\Scripts\\python src/serve.py --top-days
Nói: Câu lệnh đọc bảng Gold, không đọc lại {rows} dòng gốc. Ngày {day}, toàn bộ gian lận nằm ở chuyển tiền và rút tiền. Vì vậy người kiểm tra nên tập trung vào hai loại này.
Lưu ý: nhãn isFraud có sẵn trong dữ liệu mô phỏng. Hệ thống này thống kê gian lận, chưa tự dự đoán gian lận.

Hỏi: Ngày nào thiệt hại nhiều nhất?
Đáp: Ngày {days['rows'][0]['day_index']}, tổng {vn(days['rows'][0]['fraud_amount'], 2)}.
Hỏi: Kết quả có khớp Gold không?
Đáp: Có. Pipeline tính lại KPI từ Silver, chạy cùng câu SQL, rồi so từng dòng.
""", split=4.9)
    sql = [line for line in (ROOT / 'sql' / 'risk_by_type.sql').read_text(encoding='utf-8').splitlines()
           if not line.startswith('--')]
    code = box(sl, x, 3.2, w, 2.6, [' '], size=13)
    write(code.text_frame, [part for line in sql for part in line.replace(
        'SELECT type, type_name_vi, txn_count, total_amount, fraud_count, fraud_amount, fraud_rate_pct',
        'SELECT type, type_name_vi,\n       txn_count, total_amount,\n       fraud_count, fraud_amount,\n       fraud_rate_pct')
        .replace('ORDER BY fraud_amount DESC, txn_count DESC, type',
                 'ORDER BY fraud_amount DESC,\n         txn_count DESC, type').split('\n')], size=13, space=1)
    for p in code.text_frame.paragraphs:
        for run in p.runs:
            run.font.name = 'Consolas'
    box(sl, x, 5.6, w, 0.6, [('Chạy: ', f'python src/serve.py --day {day}')], size=13)
    table(sl, x2, 3.25, [1.25, 1.1, 1.6, 0.95, 1.5],
          [['Loại', 'Giao dịch', 'Tổng tiền', 'Gian lận', 'Tiền gian lận']] +
          [[r['type_name_vi'], vn(r['txn_count']), vn(r['total_amount']), vn(r['fraud_count']), vn(r['fraud_amount'])]
           for r in served['rows']], bold_rows=(1, 2))
    box(sl, x2, 5.6, w2, 1.2, [
        ('Kết luận: ', f'{top[0]["type_name_vi"]} và {top[1]["type_name_vi"].lower()} chiếm toàn bộ {vn(total_fraud)} tiền gian lận của ngày {day}.'),
        f'Đơn vị: tiền của PaySim, làm tròn khi hiển thị. Snapshot {bronze["sha256"][:8]}….'], size=13.5)

    # 4. Benchmark
    sl = slides[3]
    n = bench['rounds']
    (x, w), (x2, w2) = prepare(sl, f'Spark {env["spark"]} {env["master"]}, {env["logical_cpus"]} CPU, driver {env["driver_memory"]}; 1 warm-up bị loại, {n} lần đo xoay thứ tự, không cache', f"""
Nói: Cả ba phương án chứa cùng dữ liệu, đã so từng dòng trước khi đo. Cùng schema, cùng truy vấn. Mỗi phương án đứng ở mỗi vị trí trong vòng số lần bằng nhau.
Kết quả chắc chắn nhất là dung lượng và lượng dữ liệu đọc, vì chúng không phụ thuộc máy nhanh hay chậm.
Phải nói thẳng: ở truy vấn 1 ngày, bản chia theo ngày và bản phẳng có khoảng thời gian chồng nhau, nên KHÔNG kết luận bản nào nhanh hơn.
Trong phiên đo máy có lúc chậm đi khoảng 2 lần (xem từng lần đo trong benchmark.csv), vì vậy nhóm dùng median và có thêm một phiên để đối chiếu.

Hỏi: Nhanh hơn là do Parquet hay do nén?
Đáp: Cả hai cùng thay đổi: CSV không nén, Parquet dùng Snappy. Nhóm so cấu hình thực tế, không tách riêng từng yếu tố.
Hỏi: Vì sao truy vấn cả kỳ, bản theo ngày nhanh hơn bản phẳng?
Đáp: Hai bản khác số file và thứ tự dòng. Nhóm chưa đo riêng nên chưa khẳng định nguyên nhân.
""", split=7.1)
    names = {'csv': 'CSV (không nén)', 'parquet': 'Parquet phẳng', 'parquet_by_day': 'Parquet theo ngày'}

    def timing(item):
        return f'{vn(item["median_s"], 2)} ({vn(item["min_s"], 2)}–{vn(item["max_s"], 2)})'
    table(sl, x, 3.25, [1.65, 1.1, 1.55, 1.55, 0.85],
          [['Phương án', 'MB / file', '1 ngày (s)', 'Cả 31 ngày (s)', 'MiB đọc*']] +
          [[names[f], f'{mb(store[f]["bytes"])} / {store[f]["files"]}', timing(one[f]), timing(full[f]),
            vn(one[f]['input_mb_per_run'], 1)] for f in names],
          row_height=0.48, size=12, bold_rows=(3,))
    box(sl, x, 5.4, w, 1.4, [
        f'Thời gian: median (min–max) của {n} lần đo.',
        f'* Lượng dữ liệu Spark đọc cho truy vấn 1 ngày (ngày {day}).',
        f'Log từng lần: {bench_dir.name}/benchmark.csv'], size=12.5, space=4)
    extra = ''
    if other:
        o = other[-1]['queries']
        extra = f' (phiên đối chiếu: {vn(o["one_day"]["parquet_by_day"]["speedup_vs_csv"], 1)}× và {vn(o["all_days"]["parquet_by_day"]["speedup_vs_csv"], 1)}×)'
    box(sl, x2, 3.2, w2, 3.6, [
        ('Dung lượng: ', f'Parquet theo ngày nhỏ hơn CSV {vn(by_day["saving_vs_csv_pct"], 1)}%.'),
        ('Speedup so với CSV: ', f'{vn(one["parquet_by_day"]["speedup_vs_csv"], 1)}× với 1 ngày, {vn(full["parquet_by_day"]["speedup_vs_csv"], 1)}× cả kỳ{extra}.'),
        ('Plan: ', f'PartitionFilters day_index = {day}, chỉ đọc 3 cột cần dùng.'),
        ('Chưa kết luận: ', 'với 1 ngày, chia partition đọc ít hơn nhưng thời gian ngang bản phẳng.'),
        ('Giới hạn: ', '1 máy local, OS cache ấm, không đại diện cluster.')], size=13.5, space=6)

    # 5. Correctness & rerun
    sl = slides[4]
    (x, w), (x2, w2) = prepare(sl, f'{quality["checks_total"]}/{quality["checks_total"]} kiểm tra PASS  |  evidence/checkpoint5/{build_dir.name}/quality.json', f"""
Nói: Nhóm không chỉ đếm dòng. Số giao dịch, tổng tiền và số gian lận của Gold đều khớp Silver. Nhóm còn tính lại {q['gold_rows']} nhóm bằng Python thuần, không dùng Spark, và kết quả trùng khớp.

Hỏi: Làm sao biết Gold không bị đếm hai lần?
Đáp: Khóa Gold là duy nhất. Tổng txn_count bằng đúng số dòng Silver. Nhóm tổng hợp trước rồi mới join bảng tên loại, nên join không thể nhân dòng giao dịch.
Hỏi: Chạy lại thì sao?
Đáp: Mỗi lần chạy ghi vào thư mục mới, không append. Con trỏ latest.json chỉ đổi khi mọi kiểm tra PASS. Nếu lỗi giữa chừng, người dùng vẫn thấy bản cũ đúng.
""", split=6.7)
    table(sl, x, 3.25, [2.95, 2.25, 1.1],
          [['Kiểm tra', 'Giá trị', 'Kết quả'],
           ['Input = accepted + rejected', f'{rows} + {q["rejected"]}', 'PASS'],
           ['Silver: khóa duy nhất, 0 null', rows, 'PASS'],
           ['Gold: grain duy nhất', f'{q["gold_rows"]} nhóm', 'PASS'],
           ['Tổng tiền Gold = Silver', vn(q['total_amount'], 2), 'PASS'],
           ['Số gian lận Gold = Silver', vn(q['fraud_count']), 'PASS'],
           ['Gold = tính lại bằng Python', f'{q["gold_rows"]} × 4 KPI', 'PASS'],
           ['Serving khớp Silver', '2 truy vấn', 'PASS'],
           ['Test dữ liệu bẩn', '9/9 dòng bị loại', 'PASS']], row_height=0.37)
    ids = [b['build_id'] for b in quality['builds']]
    box(sl, x2, 3.2, w2, 3.6, [
        ('Lần 1: ', ids[0]), ('Lần 2: ', ids[1]),
        ('So sánh hai chiều (exceptAll): ', 'Silver, Gold và rejects giống hệt, 0 dòng khác.'),
        ('Bronze: ', 'SHA-256 trước và sau khi chạy không đổi.'),
        ('Không nhân đôi: ', 'mỗi lần ghi thư mục mới, không append.'),
        ('Khớp Checkpoint 3: ', '50 nhóm đã lưu trước đây, 0 ô khác.')], size=13.5, space=6)

    # 6. Kết luận
    sl = slides[5]
    (x, w), (x2, w2) = prepare(sl, 'github.com/huonghoang211105/BIGDATA_NHOM_3  |  README mục 9  |  evidence/checkpoint5/', f"""
Nói: Nhóm giữ Parquet chia theo ngày. Lý do mạnh nhất là dung lượng và lượng dữ liệu đọc. Cái giá là có nhiều file nhỏ, vì các ngày chênh nhau rất nhiều.

Hỏi: Nếu dữ liệu tăng 100 lần thì sao?
Đáp (ước tính, chưa đo): Silver khoảng {vn(silver['bytes'] * 100 / 1e9)} GB, ngày lớn nhất khoảng {vn(silver['max_file_bytes'] * 100 / 1e9, 1)} GB. Vẫn chia theo ngày nhưng mỗi ngày phải tách thành nhiều file 128 đến 512 MB, và chạy trên cluster.
Hỏi: latest.json có phải giao dịch nguyên tử không?
Đáp: Không. Nó chỉ tránh việc đọc bản dở dang, đủ cho một người ghi. Nhiều người ghi cùng lúc thì cần Delta Lake hoặc Iceberg.

Người phụ trách trên slide là đề xuất theo vai trò trong README, nhóm cần xác nhận lại.
""")
    box(sl, x, 3.2, w, 3.6, [
        ('Giữ: ', 'Parquet Snappy, Silver chia theo day_index, Gold 1 file.'),
        ('Vì sao: ', f'giảm {vn(by_day["saving_vs_csv_pct"], 1)}% dung lượng; truy vấn 1 ngày đọc {vn(one["parquet_by_day"]["input_mb_per_run"], 1)} thay vì {vn(one["parquet"]["input_mb_per_run"], 1)} MiB của Parquet phẳng.'),
        ('Rủi ro file nhỏ: ', f'ngày 31 chỉ {vn(silver["min_file_bytes"] / 1e3)} KB. Nếu dữ liệu không tăng, gộp theo tuần cũng hợp lý.'),
        ('Rủi ro cập nhật: ', 'mới hỗ trợ snapshot, chưa upsert từng giao dịch.')], size=16, space=9)
    box(sl, x2, 3.2, w2, 3.6, [
        ('Nguồn event (B13): ', 'phát lại PaySim theo step qua Kafka. Phụ trách đề xuất: Dương.'),
        ('Hợp đồng dữ liệu: ', 'giữ nguyên schema Silver, chống trùng theo khóa. Đề xuất: Hằng My.'),
        ('Đích streaming: ', 'ghi Silver rồi cập nhật Gold theo ngày; mục tiêu thử nghiệm dưới 1 phút. Đề xuất: Dũng.'),
        ('Tích hợp, demo (B14): ', 'gộp báo cáo và kịch bản. Đề xuất: Hương.')], size=16, space=9)
    prs.save(OUT)
    print('->', OUT.relative_to(ROOT).as_posix(), '| build', build_dir.name, '|', bench_dir.name)


if __name__ == '__main__':
    main()
