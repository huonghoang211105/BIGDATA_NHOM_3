"""Dựng báo cáo tổng kết (Checkpoint 7) dạng Word. Số đo đọc từ evidence qua checkpoint7_data.py.

    python reports/build_checkpoint7_figures.py   # vẽ hình trước
    python reports/build_checkpoint7_docx.py      # cần python-docx
    -> reports/BigData_DoAn7_Bao_Cao_Tong_Ket_Nhom3.docx
"""
from statistics import median

from docx import Document
from docx.enum.table import WD_TABLE_ALIGNMENT
from docx.enum.text import WD_ALIGN_PARAGRAPH, WD_BREAK
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.shared import Cm, Pt, RGBColor

from checkpoint7_data import REPO, ROOT, TAG, TITLE, collect, vn

OUT = ROOT / 'reports' / 'BigData_DoAn7_Bao_Cao_Tong_Ket_Nhom3.docx'
FIGURES = ROOT / 'reports' / 'figures'
FONT = 'Times New Roman'


class Report:
    def __init__(self):
        self.doc = doc = Document()
        self.tables = self.figures = 0
        sec = doc.sections[0]
        sec.page_width, sec.page_height = Cm(21), Cm(29.7)
        sec.left_margin, sec.right_margin, sec.top_margin, sec.bottom_margin = Cm(3), Cm(2), Cm(2.2), Cm(2.2)
        for name, size, before, after in (('Normal', 13, 0, 7), ('Heading 1', 16, 16, 7), ('Heading 2', 13.5, 11, 5),
                                          ('Title', 22, 0, 8)):
            style = doc.styles[name]
            style.font.name, style.font.size = FONT, Pt(size)
            fonts = style.element.get_or_add_rPr().get_or_add_rFonts()
            for key in ('w:ascii', 'w:hAnsi', 'w:eastAsia', 'w:cs'):
                fonts.set(qn(key), FONT)
            for key in ('w:asciiTheme', 'w:hAnsiTheme', 'w:eastAsiaTheme', 'w:cstheme'):
                fonts.attrib.pop(qn(key), None)
            style.paragraph_format.space_before, style.paragraph_format.space_after = Pt(before), Pt(after)
            if name != 'Normal':
                style.font.color.rgb, style.font.bold = RGBColor(0x10, 0x2A, 0x43), True
        doc.styles['Normal'].paragraph_format.line_spacing = 1.25
        footer = sec.footer.paragraphs[0]
        footer.alignment = WD_ALIGN_PARAGRAPH.CENTER
        self.field(footer, 'PAGE')

    @staticmethod
    def field(paragraph, code, text=''):
        for kind, value in (('begin', None), (None, code), ('separate', None), ('text', text), ('end', None)):
            run = paragraph.add_run(value if kind == 'text' else '')
            if kind == 'text':
                continue
            item = OxmlElement('w:instrText' if kind is None else 'w:fldChar')
            if kind is None:
                item.set(qn('xml:space'), 'preserve')
                item.text = code
            else:
                item.set(qn('w:fldCharType'), kind)
            run._r.append(item)

    def h(self, text, level=1):
        self.doc.add_heading(text, level)

    def p(self, text, align=WD_ALIGN_PARAGRAPH.JUSTIFY, **font):
        paragraph = self.doc.add_paragraph()
        paragraph.alignment = align
        run = paragraph.add_run(text)
        for key, value in font.items():
            setattr(run.font, key, value)
        return paragraph

    def steps(self, items, style='List Bullet'):
        for item in items:
            paragraph = self.doc.add_paragraph(item, style=style)
            paragraph.paragraph_format.space_after = Pt(3)

    def code(self, lines):
        paragraph = self.doc.add_paragraph()
        paragraph.paragraph_format.left_indent = Cm(0.6)
        paragraph.paragraph_format.line_spacing = 1.05
        for i, line in enumerate(lines):
            run = paragraph.add_run(line)
            run.font.name, run.font.size = 'Consolas', Pt(10)
            if i < len(lines) - 1:
                run.add_break()

    def caption(self, text, keep=False):
        paragraph = self.p(text, WD_ALIGN_PARAGRAPH.CENTER, italic=True, size=Pt(11.5))
        paragraph.paragraph_format.keep_with_next = keep
        paragraph.paragraph_format.space_after = Pt(4 if keep else 10)

    def table(self, caption, header, body, widths, numbers=(), size=11):
        self.tables += 1
        self.caption(f'Bảng {self.tables}. {caption}', keep=True)
        t = self.doc.add_table(rows=1, cols=len(header))
        t.style, t.alignment, t.autofit = 'Table Grid', WD_TABLE_ALIGNMENT.CENTER, False
        for values in body:
            t.add_row()
        for r, values in enumerate([header] + body):
            row = t.rows[r]
            props = row._tr.get_or_add_trPr()
            props.append(OxmlElement('w:cantSplit'))
            if r == 0:
                props.append(OxmlElement('w:tblHeader'))
            for c, value in enumerate(values):
                cell = row.cells[c]
                cell.width = Cm(widths[c])
                paragraph = cell.paragraphs[0]
                paragraph.paragraph_format.space_after = paragraph.paragraph_format.space_before = Pt(2)
                paragraph.paragraph_format.line_spacing = 1.0
                paragraph.paragraph_format.keep_with_next = r < len(body) and len(body) < 12
                paragraph.alignment = WD_ALIGN_PARAGRAPH.RIGHT if c in numbers else WD_ALIGN_PARAGRAPH.LEFT
                run = paragraph.add_run(str(value))
                run.font.size, run.font.bold = Pt(size), r == 0
                if r == 0:
                    shade = OxmlElement('w:shd')
                    shade.set(qn('w:val'), 'clear')
                    shade.set(qn('w:fill'), 'DCECEF')
                    cell._tc.get_or_add_tcPr().append(shade)
        self.doc.add_paragraph().paragraph_format.space_after = Pt(2)

    def figure(self, name, caption, width=16):
        self.figures += 1
        paragraph = self.doc.add_paragraph()
        paragraph.alignment = WD_ALIGN_PARAGRAPH.CENTER
        paragraph.paragraph_format.keep_with_next = True
        paragraph.add_run().add_picture(str(FIGURES / name), width=Cm(width))
        self.caption(f'Hình {self.figures}. {caption}')


def main():
    d = collect()
    run, types, days, tests, risk = d['run'], d['types'], d['days'], d['tests'], d['risk']
    env, bench, confirm = run['environment'], d['bench'], d['confirm']
    total = bench['elapsed_seconds']
    n, passed = vn(run['rows_in']), sum(t['status'] == 'PASS' for t in tests)
    risky = types['Chuyển tiền'][0] + types['Rút tiền'][0]
    share = vn(risky / run['rows_in'] * 100, 1)
    good = [r for r in d['log'] if r['status'] == 'SUCCESS' and r.get('rows_in') == run['rows_in']]  # bỏ lần chạy mẫu
    times = [r['runtime_sec'] for r in good]
    build = [r['stages_sec']['build'] for r in good]
    r = Report()

    # Trang đầu
    center = WD_ALIGN_PARAGRAPH.CENTER
    r.p('HỌC PHẦN DỮ LIỆU LỚN', center, bold=True)
    r.p('Báo cáo tổng kết đồ án – Checkpoint 7', center)
    title = r.doc.add_paragraph(TITLE, style='Title')
    title.alignment = center
    r.p('Pipeline xử lý theo lô bằng Apache Spark', center, italic=True)
    r.table('Thông tin nhóm và bản nộp', ['Mục', 'Nội dung'], [
        ['Nhóm 3', '\n'.join(m['name'] + (f' – {m["mssv"]}' if m['mssv'] else '') for m in d['members'])],
        ['Mã nguồn', f'{REPO}, tag {TAG}'],
        ['Mã băm code', f'code_sha256 = {run["code_sha256"][:12]}…, tính từ src/*.py và sql/*.sql'],
        ['Dữ liệu', f'PaySim, {vn(run["input_bytes"])} byte, {n} dòng, SHA-256 {run["snapshot_sha256"][:12]}…'],
        ['Kết quả kiểm thử', f'{passed}/{len(tests)} PASS trên bản nộp']], [4, 12])
    r.p(f'Báo cáo này trình bày hệ thống mà nhóm đã xây dựng qua bảy checkpoint. Hệ thống đọc {n} giao dịch từ một file '
        'CSV, kiểm tra chất lượng, lưu thành ba tầng Bronze, Silver, Gold rồi trả lời câu hỏi nghiệp vụ bằng Spark SQL. '
        f'Kết quả chính: toàn bộ {vn(run["fraud_count"])} vụ gian lận nằm ở hai loại giao dịch chuyển tiền và rút tiền, '
        f'tổng thiệt hại {vn(float(run["fraud_amount"]) / 1e9, 2)} tỷ theo đơn vị tiền của PaySim. Con số này khớp với bản '
        'tính lại từ file gốc bằng Python thuần, không dùng Spark.')
    r.p('Tên đề tài lúc đăng ký có cụm "theo thời gian thực". Sản phẩm nhóm hoàn thành là hệ thống xử lý theo lô, chưa có '
        'nguồn event, Kafka hay Structured Streaming. Báo cáo dùng tên đã bỏ cụm từ này để khớp với phần đã làm.')

    # 1
    r.h('1. Bài toán và yêu cầu')
    r.p(f'Trong {n} giao dịch của PaySim chỉ có {vn(run["fraud_count"])} giao dịch mang nhãn gian lận, tức khoảng '
        f'{vn(run["fraud_count"] / run["rows_in"] * 100, 2)}%. Với tỷ lệ thấp như vậy, chuyên viên giám sát rủi ro không '
        'thể kiểm tra đều mọi giao dịch. Họ cần biết trong một ngày cụ thể, loại giao dịch nào gây thiệt hại nhiều nhất để '
        'phân người kiểm tra trước.')
    r.p('Từ nhu cầu đó, nhóm đặt ra ba chức năng: nạp dữ liệu có kiểm tra nguồn gốc, tính bộ chỉ số theo ngày và loại giao '
        'dịch, và trả lời truy vấn theo ngày. Các yêu cầu phi chức năng được viết dưới dạng kiểm tra được.')
    r.table('Yêu cầu và cách nhóm kiểm chứng', ['Yêu cầu', 'Tiêu chí đạt', 'Kiểm chứng'], [
        ['Tính đúng', 'Tổng tiền và số vụ khớp tuyệt đối với file gốc', 'T03, T03-full'],
        ['Chất lượng', 'Dòng lỗi bị tách ra kèm lý do, không mất dòng nào', 'T02, T03'],
        ['Chạy lại được', 'Chạy nhiều lần cho kết quả giống hệt, không nhân đôi dữ liệu', 'T04, T04-full'],
        ['Tin cậy', 'Lỗi thì dừng, người dùng vẫn đọc được bản đúng trước đó', 'T05, T06'],
        ['Độ trễ', 'Xử lý lại toàn bộ dữ liệu trong vài phút trên một máy', 'Nhật ký chạy, mục 8']], [3, 8.6, 4.4])
    r.p('Bài toán chỉ cần kết quả theo ngày nên nhóm chọn xử lý theo lô. Nếu cần cảnh báo trong vài giây sau khi giao dịch '
        'phát sinh thì thiết kế này không đáp ứng được; mục 10 nêu những phần phải thay đổi.')

    # 2
    r.h('2. Dữ liệu')
    r.p('PaySim là bộ dữ liệu mô phỏng giao dịch tiền di động, được công bố trên Kaggle với giấy phép CC BY-SA 4.0 [1]. '
        'Trình mô phỏng được xây dựng từ nhật ký giao dịch thật của một dịch vụ tiền di động ở châu Phi, sau đó chèn thêm '
        'hành vi gian lận [2]. Vì là dữ liệu mô phỏng, các kết luận trong báo cáo chỉ đúng cho bộ dữ liệu này.')
    r.p(f'Nhóm cố định một bản duy nhất: file CSV {vn(run["input_bytes"])} byte, {n} dòng, 11 cột, nhận diện bằng mã '
        'SHA-256. Mỗi dòng là một giao dịch. Cột step là số giờ tính từ lúc bắt đầu mô phỏng, nên nhóm suy ra ngày bằng '
        'công thức floor((step − 1) / 24) + 1, được các ngày từ 1 đến 31.')
    r.table('Các cột dùng để tính chỉ số', ['Cột', 'Kiểu', 'Ý nghĩa'], [
        ['step', 'INT', 'Giờ mô phỏng, bắt đầu từ 1'],
        ['type', 'STRING', 'CASH_IN, CASH_OUT, DEBIT, PAYMENT, TRANSFER'],
        ['amount', 'DECIMAL(20,2)', 'Số tiền giao dịch'],
        ['nameOrig, nameDest', 'STRING', 'Mã tài khoản gửi và nhận'],
        ['isFraud', 'INT', 'Nhãn gian lận, 0 hoặc 1']], [4, 3.6, 8.4])
    r.p('Sáu cột còn lại gồm bốn cột số dư trước và sau giao dịch, cùng cờ isFlaggedFraud. Chúng được giữ nguyên ở Silver '
        'nhưng chưa tham gia vào chỉ số nào.')
    r.h('Đặc trưng 5V', 2)
    r.p('Về khối lượng, 493,5 MB vẫn nằm trong khả năng của một máy tính cá nhân, nên nhóm không coi đây là dữ liệu lớn '
        'theo nghĩa dung lượng. Đặc trưng đáng chú ý hơn là độ tin cậy (veracity): gian lận rất hiếm, nên chỉ cần mất hoặc '
        'trùng vài dòng là chỉ số lệch. Về tốc độ, nguồn là file tĩnh. Về đa dạng, dữ liệu chỉ có một bảng có cấu trúc. '
        'Giá trị nằm ở chỗ thu hẹp phạm vi phải kiểm tra, trình bày ở mục 9.')
    r.h('Chất lượng đo được', 2)
    r.p('Trên toàn bộ dữ liệu có 0 giá trị null và 0 dòng bị loại. PaySim không có mã giao dịch nên nhóm phải tự tìm khóa. '
        'Riêng nameOrig có 9.298 giá trị lặp, cặp (step, nameOrig) còn 47 cặp trùng, còn bộ ba (step, nameOrig, nameDest) '
        'là duy nhất. Có 16 giao dịch số tiền bằng 0; nhóm giữ lại vì cả 16 đều mang nhãn gian lận.')

    # 3
    r.h('3. Kiến trúc')
    r.figure('cp7_kien_truc.png', 'Kiến trúc đã triển khai')
    r.p('Mọi ô trong hình đều là code đã chạy. File src/run_pipeline.py gọi lần lượt các bước: đọc cấu hình, nạp dữ liệu, '
        'xác minh Bronze, khởi động Spark, xây Silver và Gold, lấy dấu vân tay nội dung, chạy truy vấn mẫu và công bố. '
        'Người dùng chỉ gõ một lệnh.')
    r.p(f'Điểm quyết định của thiết kế là bước công bố. Mỗi lần chạy ghi ra một thư mục mới, không ghi đè lần trước. Khi cả '
        f'{d["quality"]["checks_total"]} kiểm tra đều đạt, file latest.json mới được đổi để trỏ sang thư mục mới, bằng lệnh '
        'os.replace nên người đọc không gặp file ghi dở. Nếu có một kiểm tra sai, chương trình trả mã lỗi 1 và latest.json '
        'giữ nguyên.')
    r.table('Các lựa chọn chính và đánh đổi', ['Lựa chọn', 'Lý do', 'Cái giá phải trả'], [
        ['Batch', 'Câu hỏi theo ngày, nguồn là file tĩnh; chạy lại cho kết quả giống hệt',
         'Không báo được gian lận khi giao dịch vừa phát sinh'],
        ['Spark', 'Cùng một đoạn code chạy được trên một máy và trên cluster',
         'Tốn thời gian khởi động; với 500 MB, công cụ đơn máy như DuckDB hay pandas là đủ'],
        ['Parquet theo ngày', 'Truy vấn lọc theo ngày, chỉ đọc vài cột', 'File nhỏ và không đều giữa các ngày'],
        ['Thư mục mới mỗi lần chạy', 'Bản lỗi không làm hỏng bản đang phục vụ', 'Tốn khoảng 255 MB mỗi lần, phải dọn tay'],
        ['Spark SQL qua dòng lệnh', 'Gold chỉ 152 dòng, một nhóm người dùng', 'Chưa có giao diện web hay API']],
        [3.4, 6.6, 6])

    # 4
    r.h('4. Nạp dữ liệu và xử lý')
    r.h('Nạp dữ liệu', 2)
    r.p('Script src/ingest_paysim.py kiểm file nguồn trước khi nhận: file phải tồn tại, đủ 11 cột và có SHA-256 trùng với '
        'metadata/source.json. Đạt thì file được chép nguyên trạng vào Bronze kèm manifest ghi mã lần chạy, thời điểm nạp, '
        'dung lượng và mã băm. Nếu bản trùng đã có sẵn, script báo SKIPPED_DUPLICATE và không chép thêm.')
    r.p('Lần chạy trên máy thứ hai cho thấy một lỗi mà máy đầu không gặp: manifest lưu trong Git trỏ tới đường dẫn dữ liệu '
        'của máy đầu, nên pipeline dừng ở bước xác minh. Nhóm sửa để script kiểm file có thật rồi mới giữ con trỏ, và thêm '
        'tình huống này vào bài kiểm thử T06.')
    r.h('Từ Bronze sang Silver', 2)
    r.p('Spark đọc CSV với schema khai báo sẵn ở chế độ FAILFAST. Nếu cột tiền có chữ, job dừng ngay thay vì âm thầm đổi '
        'thành null. Sau đó tên loại giao dịch được cắt khoảng trắng và viết hoa, rồi mỗi dòng đi qua bảy quy tắc.')
    r.table('Bảy quy tắc chất lượng', ['Mã lý do', 'Điều kiện bị loại', 'Số dòng lỗi trong dữ liệu mẫu'], [
        ['null_value', 'Có cột bất kỳ bị null', 2], ['blank_text', 'type, nameOrig hoặc nameDest rỗng', 1],
        ['step_below_1', 'step nhỏ hơn 1', 1], ['negative_amount', 'Số tiền âm', 1],
        ['bad_flag', 'isFraud hoặc isFlaggedFraud khác 0 và 1', 1], ['unknown_type', 'Loại giao dịch không có trong danh mục', 1],
        ['duplicate_key', 'Trùng (step, nameOrig, nameDest)', 2]], [3.8, 7.6, 4.6], numbers=(2,))
    r.p('Dòng vi phạm được ghi sang bảng rejects kèm lý do. Với khóa trùng, nhóm tách mọi bản sang rejects vì không có căn cứ '
        'để nói bản nào đúng. Do dữ liệu thật không có dòng lỗi, bảy quy tắc được chứng minh bằng chín dòng lỗi tự tạo.')
    r.h('Từ Silver sang Gold', 2)
    r.p('Gold có một dòng cho mỗi cặp ngày và loại giao dịch. Các chỉ số gồm số giao dịch, tổng tiền, tiền trung bình, số '
        'vụ gian lận, tiền gian lận và tỷ lệ gian lận. Muốn có tỷ lệ của nhiều ngày thì phải chia lại tổng số vụ cho tổng '
        'số giao dịch; lấy trung bình cột tỷ lệ sẽ sai vì các ngày có quy mô khác nhau.')
    r.p('Quyết định quan trọng nhất ở bước này là tổng hợp trước rồi mới nối bảng tên loại. Nếu nối trước mà bảng tên lỡ có '
        'khóa trùng, mỗi giao dịch sẽ bị nhân lên và tổng tiền sai. Pipeline vẫn kiểm khóa type duy nhất trước khi nối. Bảng '
        'tên loại chỉ có năm dòng nên Spark dùng broadcast join, không phải xáo trộn bảng lớn. Ở Checkpoint 3, khi nhóm nối '
        f'trên dữ liệu chi tiết, số dòng trước và sau đều là {n}.')
    r.table(f'Đối soát số dòng và tổng tiền, lần chạy {run["run_id"]}', ['Đại lượng', 'Giá trị'], [
        ['Dòng đầu vào', n], ['Dòng được nhận vào Silver', vn(run['rows_accepted'])],
        ['Dòng bị loại', vn(run['rows_rejected'])], ['Dòng Gold', run['gold_rows']],
        ['Tổng tiền, Silver và Gold bằng nhau', vn(float(run['total_amount']), 2)],
        ['Số vụ gian lận', vn(run['fraud_count'])], ['Tiền gian lận', vn(float(run['fraud_amount']), 2)]],
        [9, 6], numbers=(1,))
    r.p('Gold có 152 dòng thay vì 31 × 5 = 155 vì ba cặp ngày và loại không phát sinh giao dịch nào.')
    r.p('Pipeline có ba chỗ phải xáo trộn dữ liệu giữa các phân vùng (shuffle): đếm khóa trùng, chia lại theo ngày khi ghi '
        'Silver, và gom nhóm ra Gold. Bước gom nhóm rẻ vì Spark cộng dồn trong từng phân vùng trước, chỉ gửi đi vài trăm '
        'dòng. Bước đếm khóa trùng phải gửi khóa của mọi giao dịch, nên nhóm dự đoán đây là chỗ nghẽn đầu tiên khi dữ liệu lớn lên.')

    # 5
    disk = run['silver_disk']
    r.h('5. Lưu trữ và phục vụ truy vấn')
    r.table('Ba tầng lưu trữ', ['Tầng', 'Nội dung', 'Định dạng', 'Kích thước'], [
        ['Bronze', 'File gốc và manifest, không sửa', 'CSV', f'{vn(run["input_bytes"] / 1e6, 1)} MB, 1 file'],
        ['Silver', '1 dòng = 1 giao dịch hợp lệ', 'Parquet Snappy, chia theo day_index',
         f'{vn(disk["bytes"] / 1e6, 1)} MB, {disk["files"]} file'],
        ['Gold', '1 dòng = 1 ngày × 1 loại', 'Parquet Snappy',
         f'{vn(run["gold_disk"]["bytes"] / 1e3, 1)} KB, {run["gold_disk"]["files"]} file']], [2.2, 5.4, 4.6, 3.8])
    r.p('Parquet lưu theo cột và giữ kiểu dữ liệu, nên truy vấn chỉ đọc những cột cần dùng [3]. Nhóm chia Silver theo '
        'day_index vì đó là cột người dùng lọc và chỉ có 31 giá trị. Chia theo nameOrig thì sẽ có hơn 6 triệu giá trị, '
        'kéo theo rất nhiều file nhỏ. Các ngày lệch nhau mạnh, từ 272 đến 574.255 dòng, nên nhóm ép mỗi ngày đúng một file.')
    r.p('Tầng phục vụ gồm hai câu SQL trong thư mục sql, chạy qua src/serve.py. Câu thứ nhất so các loại giao dịch trong một '
        'ngày, câu thứ hai liệt kê năm ngày thiệt hại nhiều nhất. Trước khi công bố, pipeline chạy cả hai câu trên Gold và '
        'trên bộ chỉ số tính lại từ Silver; kết quả phải trùng nhau.')
    r.code(['python src/serve.py --day 17', 'python src/serve.py --top-days'])
    r.table('Kết quả truy vấn ngày 17', ['Loại giao dịch', 'Số giao dịch', 'Số vụ gian lận', 'Tiền gian lận', 'Tỷ lệ (%)'],
            [[x['type_name_vi'], vn(x['txn_count']), vn(x['fraud_count']), vn(x['fraud_amount'], 2),
              vn(x['fraud_rate_pct'], 3)] for x in risk], [3.4, 3, 3.2, 3.9, 2.5], numbers=(1, 2, 3, 4))

    # 6
    r.h('6. Hiệu năng')
    r.p('Nhóm thực hiện ba thí nghiệm ở ba phạm vi khác nhau. Mỗi thí nghiệm chỉ đổi một thứ, dùng cùng dữ liệu và cùng máy '
        'cho hai bên, bỏ một lần khởi động (warm-up) mỗi bên rồi chạy xen kẽ. Thời gian luôn bao gồm một action thật: ghi file '
        'hoặc lấy kết quả về. Do khác phạm vi và khác máy, các mức cải thiện không cộng dồn với nhau.')
    lines = [['CP4: đếm dòng trùng bằng hash', 5, '154,751', '135,565', '1,14×'],
             ['CP5: truy vấn một ngày, CSV sang Parquet', 9, '1,347', '0,246', '5,47×'],
             ['CP6: cả pipeline, phân loại CSV một lần', bench['runs_per_variant'], vn(total['baseline']['median'], 3),
              vn(total['optimized']['median'], 3), f'{vn(total["speedup"], 2)}×']]
    if confirm:
        again = confirm['elapsed_seconds']
        lines.append(['CP7: đo lại thí nghiệm CP6 trên bản nộp', confirm['runs_per_variant'],
                      vn(again['baseline']['median'], 3), vn(again['optimized']['median'], 3),
                      f'{vn(again["speedup"], 2)}×'])
    r.table('Trung vị thời gian trước và sau thay đổi', ['Thí nghiệm', 'Lần đo mỗi bên', 'Trước (s)', 'Sau (s)', 'Speedup'],
            lines, [6.6, 2.6, 2.4, 2.4, 2], numbers=(1, 2, 3, 4))
    r.h('Đếm dòng trùng (Checkpoint 4)', 2)
    r.p('Bản cũ gom nhóm theo cả 11 cột để tìm dòng trùng, khiến toàn bộ dữ liệu phải đi qua shuffle. Bản mới băm 11 cột '
        'thành một số 64 bit, gom nhóm theo số đó, rồi chỉ kiểm đủ 11 cột với những mã băm xuất hiện hơn một lần. Lượng '
        'shuffle giảm từ 413,8 xuống 67,6 MiB, dữ liệu tràn ra đĩa giảm từ 815,2 xuống 217,0 MiB. Thời gian giảm 19,2 giây, '
        'lớn hơn biên độ dao động 13,2 giây của bản cũ.')
    r.h('Định dạng lưu trữ (Checkpoint 5)', 2)
    r.p('Đây là thay đổi có lợi nhất. Với truy vấn một ngày, Spark chỉ mở đúng thư mục của ngày đó và đọc 2,7 MiB, trong khi '
        'bản CSV phải đọc hết 528,4 MiB. Trung vị giảm từ 1,347 xuống 0,246 giây. So riêng hai kiểu Parquet, bản chia theo '
        'ngày không nhanh hơn rõ rệt bản không chia (0,246 và 0,255 giây, khoảng đo chồng nhau); lợi ích đã chứng minh là '
        'lượng dữ liệu đọc giảm từ 12,8 xuống 2,7 MiB.')
    r.h('Cả pipeline (Checkpoint 6 và 7)', 2)
    r.figure('cp7_benchmark_pipeline.png', 'Năm vòng đo xen kẽ của cả pipeline, Checkpoint 6', 14.5)
    r.p('Bản cũ đọc và phân loại CSV hai lần: một lần để ghi Silver, một lần để ghi rejects. Bản mới giữ bảng đã phân loại '
        f'trong bộ nhớ nên chỉ làm một lần. Bản mới nhanh hơn ở cả năm vòng, nhưng trung vị chỉ giảm từ '
        f'{vn(total["baseline"]["median"], 1)} xuống {vn(total["optimized"]["median"], 1)} giây và khoảng đo của hai bên còn '
        'chồng nhau.')
    if confirm:
        b, o = again['baseline'], again['optimized']
        faster = sum(y < x for x, y in zip(b['runs'], o['runs']))
        r.p(f'Trước khi nộp, nhóm đo lại thí nghiệm này trên đúng bản code cuối, mỗi bên {confirm["runs_per_variant"]} lần. '
            f'Bản cũ có trung vị {vn(b["median"], 1)} giây (từ {vn(b["min"], 1)} đến {vn(b["max"], 1)}), bản mới '
            f'{vn(o["median"], 1)} giây (từ {vn(o["min"], 1)} đến {vn(o["max"], 1)}); bản mới nhanh hơn ở {faster} trên '
            f'{len(b["runs"])} vòng. ' + (
                'Khoảng đo của hai bên chồng nhau gần hết. Vì vậy nhóm rút lại nhận định rằng bản mới nhanh hơn ở mức cả '
                'pipeline: mức chênh nhỏ hơn dao động của máy. Thay đổi vẫn được giữ vì không làm sai kết quả.'
                if again['ranges_overlap'] else 'Khoảng đo của hai bên không chồng nhau.') +
            ' Mọi lần chạy của hai bên đều cho cùng nội dung Silver và Gold.')
    r.p(f'Môi trường đo của CP5 đến CP7: Spark {env["spark"]}, chế độ {env["master"]}, {env["logical_cpus"]} CPU logic, bộ '
        f'nhớ driver {env["driver_memory"]}, Python {env["python"]}, Java {env["java"]}. CP4 đo trên một máy khác có 8 CPU '
        'logic và 7,8 GiB RAM. Tất cả là số đo trên một máy với bộ đệm hệ điều hành đã ấm, nên không suy ra được cho cluster.')

    # 7
    r.h('7. Kiểm thử và phục hồi')
    session = tests[0]['evidence'].split(';')[0].rsplit('/', 1)[0]
    r.p(f'File tests/test_e2e.py gọi đúng các lệnh mà người dùng gõ. Sáu bài đầu dùng 17 giao dịch do nhóm tự viết, gồm 8 dòng '
        f'đúng và 9 dòng lỗi, với kết quả mong đợi được tính tay. Hai bài sau chạy trên PaySim đầy đủ. Kết quả trên bản nộp là '
        f'{passed}/{len(tests)} PASS, log lưu tại {session}.')
    status = {t['test_id']: t['status'] for t in tests}
    r.table('Kết quả kiểm thử trên bản nộp', ['Mã', 'Mong đợi', 'Thực đo', 'Kết quả'], [[*x, status[x[0]]] for x in (
        ('T01', 'Gold và hai truy vấn bằng kết quả tính tay', 'Khớp, tổng tiền 2.851,10'),
        ('T02', '9 dòng lỗi bị loại đúng lý do; sai kiểu thì dừng', '9/9 đúng; sai kiểu: exit 1 ở bước build'),
        ('T03', '17 = 8 + 9; tổng tiền các tầng bằng nhau', '2.851,10 ở Silver và Gold; gian lận 1.400,60'),
        ('T04', 'Chạy lần hai không thêm bản gốc, bảng giống hệt', 'SKIPPED_DUPLICATE; ba bảng giống hệt'),
        ('T05', 'Bốn lỗi đều bị chặn, bản đang phục vụ không đổi', '4/4 exit 1; không đổi byte nào'),
        ('T06', 'Khôi phục đầu vào, chạy lại giống T01', 'Exit 0, giống hệt T01'),
        ('T03-full', '152 nhóm khớp bản tính lại không dùng Spark', '0 nhóm lệch'),
        ('T04-full', 'Hai lần chạy PaySim giống hệt', 'Silver, Gold, rejects giống hệt'))], [2, 6, 5.8, 2.2], size=10.5)
    r.p('T03-full là bằng chứng mạnh nhất về tính đúng. Nhóm đọc lại file CSV gốc bằng thư viện csv của Python, cộng tiền '
        'bằng số nguyên theo đơn vị xu, rồi so 152 nhóm với bốn chỉ số mỗi nhóm. Cách tính này không dùng chung đoạn code nào '
        'với pipeline Spark, nên một lỗi logic ở Spark khó lọt qua cả hai.')
    r.p('T05 tạo bốn lỗi: xóa file đầu vào, làm hỏng file cấu hình, sửa một số tiền trong dữ liệu, và khai sai tổng tiền mong '
        'đợi. Lỗi cuối chỉ lộ ra khi Silver và Gold đã ghi xong. Sau cả bốn lỗi, nhóm băm lại latest.json và toàn bộ file '
        'đang phục vụ, mã băm không đổi.')
    r.p('Quy trình phục hồi là sửa nguyên nhân rồi chạy lại đúng lệnh cũ. Trên hệ thống một máy, nhóm chưa kiểm được trường hợp '
        'mất worker. Khi chạy cluster, Spark tính lại các phân vùng bị mất, nhưng điều đó phải được thử riêng.')

    # 8
    slow = max(good, key=lambda x: x['runtime_sec'])
    r.h('8. Vận hành và giám sát')
    r.p('Mỗi lần chạy, kể cả khi lỗi, thêm một dòng vào logs/pipeline_runs.jsonl. Dòng này có mã lần chạy, thời điểm, mã băm '
        'code, mã băm dữ liệu, số dòng nhận và loại, thời gian từng bước, trạng thái, bước lỗi và lý do. Lệnh '
        'python src/run_pipeline.py --status in ra mười lần gần nhất. Khi một job lỗi, người vận hành đọc cột failed_stage '
        'để biết phải sửa cấu hình, file nguồn hay dữ liệu.')
    r.p(f'Nhật ký cũng cho thấy một điểm chưa ổn: thời gian chạy dao động. Qua {len(good)} lần chạy thành công trên PaySim đầy '
        f'đủ, thời gian từ {vn(min(times), 1)} đến {vn(max(times), 1)} giây, trung vị {vn(median(times), 1)} giây. Lần chậm '
        f'nhất mất {vn(slow["stages_sec"]["build"], 1)} giây riêng cho bước build, so với trung vị {vn(median(build), 1)} giây '
        'của bước này. Kết quả của mọi lần đều giống nhau.')
    r.table('Thời gian các lần chạy PaySim đầy đủ', ['Lần chạy', 'Cả pipeline (s)', 'Bước build (s)', 'Trạng thái'],
            [[x['run_id'], vn(x['runtime_sec'], 1), vn(x['stages_sec']['build'], 1), x['status']] for x in good],
            [6.6, 3.2, 3.2, 3], numbers=(1, 2))
    r.p('So thời gian từng bước thì thấy khi một lần chạy bị chậm, gần như mọi bước cùng chậm. Bước lấy dấu vân tay mất '
        'khoảng 1,4 giây ở phiên benchmark ngày 18/12 nhưng khoảng 2,9 giây ở phần lớn lần chạy ngày 28/12. Bước nạp dữ '
        'liệu, vốn chủ yếu là băm file và không dùng Spark, cũng tăng từ 0,6 lên hơn 0,9 giây. Dữ liệu và phần code xử lý '
        'không đổi, nên nguyên nhân nằm ở tốc độ chung của máy lúc chạy. Nhóm có ghi RAM trống trong phiên '
        '28/12: vòng đo chậm nhất trong số các vòng có mẫu lại có nhiều RAM trống, nên thiếu RAM không giải thích được. '
        'Chế độ nguồn, nhiệt độ hoặc ứng dụng chạy nền là các khả năng còn lại, chưa kiểm được.')

    # 9
    top = d['top'][0]
    r.h('9. Kết quả nghiệp vụ')
    r.table('Gian lận theo loại giao dịch, cả 31 ngày',
            ['Loại giao dịch', 'Số giao dịch', 'Số vụ gian lận', 'Tiền gian lận', 'Tỷ lệ (%)'],
            [[name, vn(v[0]), vn(v[1]), vn(v[2], 2), vn(v[1] * 100 / v[0], 3)]
             for name, v in sorted(types.items(), key=lambda x: (-x[1][2], -x[1][0]))], [3.4, 3, 3.2, 4.2, 2.3],
            numbers=(1, 2, 3, 4))
    r.p(f'Gian lận chỉ xuất hiện ở chuyển tiền và rút tiền. Hai loại này chiếm {share}% số giao dịch, nên chuyên viên có thể bỏ '
        'qua hơn một nửa số giao dịch mà không sót vụ nào trong bộ dữ liệu này. Số vụ và số tiền của hai loại gần bằng nhau, '
        'nhưng tỷ lệ gian lận của chuyển tiền cao hơn khoảng bốn lần. Nếu nhân lực ít, nên kiểm tra chuyển tiền trước.')
    r.figure('cp7_gian_lan_theo_ngay.png', 'Tiền gian lận theo ngày mô phỏng, tính từ bảng Gold', 15)
    r.p(f'Ngày {top["day_index"]} thiệt hại nhiều nhất, {vn(float(top["fraud_amount"]) / 1e6, 1)} triệu với {top["fraud_count"]} '
        f'vụ. Số vụ mỗi ngày khá đều, từ {min(v[1] for v in days.values())} đến {max(v[1] for v in days.values())}, dù số giao '
        f'dịch chênh nhau hàng nghìn lần. Riêng ngày 31, cả {days[31][0]} giao dịch đều là gian lận. Dữ liệu thật khó có hình '
        'dạng như vậy; đây là dấu vết của trình mô phỏng, và là lý do không nên mang các tỷ lệ này áp dụng cho ngân hàng.')

    # 10
    r.h('10. Giới hạn và hướng phát triển')
    r.steps([
        'Hệ thống thống kê theo nhãn isFraud có sẵn. Chưa có mô hình nào dự đoán cho giao dịch mới.',
        'Chưa xử lý theo luồng và chưa dùng Kafka.',
        'Chỉ chạy trên một máy, mỗi lúc một tiến trình ghi. Chưa thử trên cluster.',
        'Mỗi bản dữ liệu mới phải cập nhật mã băm và số đối soát trong file cấu hình bằng tay.',
        'Các bản build cũ, khoảng 255 MB mỗi bản, phải xóa tay.'])
    r.h('Nếu dữ liệu tăng 100 lần', 2)
    r.p('Phần này là suy luận theo tỷ lệ, nhóm chưa đo. File gốc sẽ vào khoảng 50 GB và Silver khoảng 25 GB. Việc kiểm tra đầu '
        'tiên là bước đếm khóa trùng, vì nó đưa khóa của mọi giao dịch qua shuffle và dễ tràn ra đĩa. Tiếp theo là bước đọc CSV; '
        'nên yêu cầu nguồn gửi Parquet, chia thành nhiều file. Cách chia theo ngày vẫn dùng được, nhưng mỗi ngày phải tách '
        'thành nhiều file khoảng 128 đến 512 MB, vì ngày lớn nhất sẽ khoảng 2,3 GB. Bước đối chiếu bằng Python thuần chạy '
        'tuần tự nên khi đó chỉ nên áp dụng trên mẫu.')
    r.h('Nếu cần kết quả sau vài giây', 2)
    r.p('Nguồn file phải được thay bằng nguồn event như Kafka, và bước xử lý chuyển sang Structured Streaming có checkpoint. '
        'Khóa (step, nameOrig, nameDest) dùng được để khử trùng trong một khoảng thời gian giới hạn. Schema Silver và bảy quy tắc '
        'chất lượng giữ lại được. Bước đối soát tổng tiền sau mỗi lần chạy thì phải thiết kế lại, vì luồng không có điểm kết thúc.')

    # 11
    r.h('11. Thay đổi từ Checkpoint 1 đến 7')
    r.table('Quyết định thay đổi qua từng checkpoint', ['Checkpoint', 'Kết quả', 'Điều nhóm thay đổi'], [
        ['1–2', 'Môi trường, nạp dữ liệu, manifest', 'Nhận diện dữ liệu theo SHA-256, chạy lại không sinh bản sao'],
        ['3', 'Pipeline Spark, 152 nhóm chỉ số', 'Đọc dữ liệu qua manifest thay cho đường dẫn cố định'],
        ['4', 'Đo và tối ưu bước đếm trùng', 'Chỉ kết luận nhanh hơn khi mức giảm lớn hơn dao động'],
        ['5', 'Silver, Gold dạng Parquet', 'Tổng hợp trước rồi mới nối bảng tên loại'],
        ['6', 'Một lệnh chạy cả pipeline, 8 bài kiểm thử', 'Chỉ công bố khi mọi kiểm tra đạt; sửa lỗi lộ ra trên máy thứ hai'],
        ['7', 'Kiểm thử và đo lại trên bản nộp', 'Đổi tên đề tài cho khớp với hệ thống xử lý theo lô']], [2.4, 5.6, 8])

    # 12
    r.h('12. Đóng góp của thành viên')
    r.table('Phân công và minh chứng', ['Thành viên', 'Phần phụ trách', 'Minh chứng trong repo'], [
        ['Hoàng Thị Diệu Hương', 'Pipeline Spark CP3, công cụ đo và tối ưu CP4, tổng hợp tài liệu',
         'Commit eee6567, ae84592, d2b15a5; reports/checkpoint2–4.md'],
        ['Nguyễn Thị Hằng My', 'Schema, các phép biến đổi, quy tắc chất lượng', 'Phụ trách bài kiểm thử T02'],
        ['Nguyễn Hoàng Dương', 'Môi trường, nạp dữ liệu, kiểm manifest, chạy lại',
         'Commit 694f102, eccd48e, f3cbc2b; phụ trách T04, T05'],
        ['Thân Văn Dũng', 'Lưu trữ và truy vấn CP5, pipeline một lệnh và kiểm thử CP6',
         'Commit 4a4e7f2, 28bb00e, aa67755; phụ trách T03, T06']], [4, 6.2, 5.8])
    r.p('Chi tiết từng người nằm trong file reports/dong-gop-ca-nhan.md.')

    # Phụ lục
    r.h('Phụ lục A. Cách chạy lại')
    r.p('Cần Python 3.11 hoặc 3.12 và Java 17; trên Windows cần thêm winutils. Dữ liệu mẫu có sẵn trong repo nên ba lệnh đầu '
        'không cần tải PaySim. README mục 10 và 11 có hướng dẫn đầy đủ và cách xử lý lỗi.')
    r.code(['python -m pip install -r requirements.txt',
            'python src/run_pipeline.py --config config/pipeline.fixture.json',
            'python tests/test_e2e.py', '',
            '# PaySim đầy đủ: đặt file Kaggle vào data/raw/paysim_data.csv',
            'python src/run_pipeline.py', 'python src/serve.py --day 17', 'python tests/test_e2e.py --full',
            'python src/pipeline_benchmark.py --runs 5'])
    r.h('Phụ lục B. Vị trí minh chứng')
    evidence = [['Lần chạy PaySim đầy đủ', run['evidence']], ['Log kiểm thử', session],
                ['Bảng kiểm thử', 'reports/test-results-checkpoint7.csv'],
                ['Benchmark CP4', 'evidence/checkpoint4/exp1, benchmark.csv'],
                ['Benchmark CP5', 'evidence/checkpoint5/bench_20261216T162000Z'],
                ['Benchmark CP6', 'evidence/checkpoint6/bench_20261218T010146Z']]
    if confirm:
        evidence.append(['Benchmark đo lại CP7', d['confirm_dir'].relative_to(ROOT).as_posix()])
    evidence += [['Physical plan', 'evidence/checkpoint5/bench_20261216T162000Z/plan_*.txt'],
                 ['Chạy trên máy thứ hai', 'evidence/checkpoint6/tests/may_thu_hai_*.txt'],
                 ['Lỗi và rủi ro', 'reports/issue-log.md']]
    r.table('Bản đồ minh chứng', ['Nội dung', 'Đường dẫn'], evidence, [5, 11], size=10.5)
    r.h('Tài liệu tham khảo')
    for text in (
            '[1] E. Lopez-Rojas. Synthetic Financial Datasets For Fraud Detection. Kaggle. '
            'https://www.kaggle.com/datasets/ealaxi/paysim1',
            '[2] E. A. Lopez-Rojas, A. Elmir, S. Axelsson. PaySim: A financial mobile money simulator for fraud detection. '
            'The 28th European Modeling and Simulation Symposium (EMSS), Larnaca, Cyprus, 2016.',
            '[3] Apache Spark. Parquet Files – Spark 3.5.7 Documentation. '
            'https://spark.apache.org/docs/3.5.7/sql-data-sources-parquet.html'):
        r.p(text, WD_ALIGN_PARAGRAPH.LEFT)
    r.doc.core_properties.title, r.doc.core_properties.author = TITLE, 'Nhóm 3'
    r.doc.save(OUT)
    print('->', OUT.relative_to(ROOT).as_posix())
    if not all(m['mssv'] for m in d['members']):
        print('CHÚ Ý: chưa có MSSV. Điền reports/thanh_vien.json rồi chạy lại.')


if __name__ == '__main__':
    main()
