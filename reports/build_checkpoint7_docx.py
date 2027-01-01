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
        for column, width in zip(t.columns, widths):
            column.width = Cm(width)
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
    transfer, cash_out = types['Chuyển tiền'], types['Rút tiền']
    share = vn((transfer[0] + cash_out[0]) / run['rows_in'] * 100, 1)
    good = [r for r in d['log'] if r['status'] == 'SUCCESS' and r.get('rows_in') == run['rows_in']]  # bỏ lần chạy mẫu
    times = [r['runtime_sec'] for r in good]
    r = Report()

    # Trang đầu
    center = WD_ALIGN_PARAGRAPH.CENTER
    r.p('HỌC PHẦN DỮ LIỆU LỚN', center, bold=True)
    r.p('Báo cáo tổng kết đồ án, Checkpoint 7', center)
    title = r.doc.add_paragraph(TITLE, style='Title')
    title.alignment = center
    r.p('Pipeline xử lý theo lô bằng Apache Spark', center, italic=True)
    r.table('Thông tin nhóm và bản nộp', ['Mục', 'Nội dung'], [
        ['Nhóm 3', '\n'.join(m['name'] + (f' – {m["mssv"]}' if m['mssv'] else '') for m in d['members'])],
        ['Mã nguồn', f'{REPO}, tag {TAG}'],
        ['Mã băm code', f'code_sha256 = {run["code_sha256"][:12]}…, tính từ src/*.py và sql/*.sql'],
        ['Dữ liệu', f'PaySim, {vn(run["input_bytes"])} byte, {n} dòng, SHA-256 {run["snapshot_sha256"][:12]}…'],
        ['Kết quả kiểm thử', f'{passed}/{len(tests)} PASS trên bản nộp']], [4, 12])
    r.p(f'Mỗi ngày, loại giao dịch nào gây thiệt hại gian lận lớn nhất? Để trả lời câu hỏi này, nhóm xây dựng một pipeline '
        f'Spark đọc {n} giao dịch PaySim từ file CSV, tách dòng lỗi, lưu dữ liệu qua ba tầng Bronze, Silver, Gold và cho '
        f'truy vấn bằng Spark SQL. Cả {vn(run["fraud_count"])} vụ gian lận trong dữ liệu đều là chuyển tiền hoặc rút tiền, '
        f'với tổng thiệt hại {vn(float(run["fraud_amount"]) / 1e9, 2)} tỷ theo đơn vị tiền của PaySim. Nhóm đã tính lại các '
        'con số này từ file gốc bằng Python thuần, không qua Spark, và hai cách tính cho cùng kết quả.')
    r.p('Tên đề tài lúc đăng ký có cụm "theo thời gian thực". Hệ thống đã làm chạy theo lô, chưa có nguồn event, Kafka hay '
        'Structured Streaming, nên báo cáo bỏ cụm từ đó khỏi tên.')

    # 1
    r.h('1. Bài toán và yêu cầu')
    r.p(f'Cứ 10.000 giao dịch PaySim thì có khoảng {vn(run["fraud_count"] / run["rows_in"] * 1e4, 0)} vụ gian lận '
        f'({vn(run["fraud_count"])} trên {n}). Chuyên viên giám sát rủi ro không thể xem từng giao dịch, và nếu chia đều '
        'người kiểm tra cho năm loại giao dịch thì phần lớn công sức rơi vào những loại không có vụ nào. Họ cần một bảng số '
        'cho biết trong ngày đang xét, loại nào thiệt hại nhiều nhất.')
    r.p('Hệ thống vì thế phải làm được ba việc: nạp dữ liệu và kiểm tra nguồn gốc, tính chỉ số theo ngày và loại giao dịch, '
        'trả lời truy vấn theo ngày. Bảng 2 liệt kê các yêu cầu về chất lượng của hệ thống, mỗi yêu cầu gắn với một bài kiểm '
        'thử hoặc một số đo.')
    r.table('Yêu cầu và cách nhóm kiểm chứng', ['Yêu cầu', 'Tiêu chí đạt', 'Kiểm chứng'], [
        ['Tính đúng', 'Tổng tiền và số vụ khớp tuyệt đối với file gốc', 'T03, T03-full'],
        ['Chất lượng', 'Dòng lỗi bị tách ra kèm lý do, không mất dòng nào', 'T02, T03'],
        ['Chạy lại được', 'Chạy nhiều lần cho kết quả giống hệt, không nhân đôi dữ liệu', 'T04, T04-full'],
        ['Tin cậy', 'Lỗi thì dừng, người dùng vẫn đọc được bản đúng trước đó', 'T05, T06'],
        ['Thời gian', 'Xử lý lại toàn bộ dữ liệu trong vài phút trên một máy', 'Nhật ký chạy, mục 8']], [3, 8.6, 4.4])
    r.p('Câu hỏi được đặt theo ngày và nguồn là một file tĩnh, nên nhóm chọn xử lý theo lô. Cách này không dùng được nếu phải '
        'cảnh báo trong vài giây sau khi giao dịch phát sinh. Mục 10 bàn về những phần phải thay khi đó.')

    # 2
    r.h('2. Dữ liệu')
    r.p('PaySim là dữ liệu mô phỏng giao dịch tiền di động, phát hành trên Kaggle theo giấy phép CC BY-SA 4.0 [1]. Trình mô '
        'phỏng dựa trên một mẫu giao dịch thật lấy từ nhật ký của một dịch vụ tiền di động ở một nước châu Phi [2, tr. 249]. Bài báo '
        'giới thiệu PaySim để phần chèn hành vi gian lận ra ngoài phạm vi [2, tr. 249], nên không cho biết nhãn isFraud trong bản '
        'Kaggle được sinh ra thế nào. Do đó các tỷ lệ gian lận trong báo cáo chỉ nói về bộ dữ liệu này.')
    r.p(f'Nhóm dùng đúng một bản dữ liệu: file CSV {vn(run["input_bytes"])} byte, {n} dòng, 11 cột, nhận diện bằng SHA-256. '
        'Mỗi dòng là một giao dịch. Cột step đếm số giờ từ lúc bắt đầu mô phỏng, từ đó tính được ngày theo công thức '
        'floor((step − 1) / 24) + 1, cho kết quả từ 1 đến 31.')
    r.table('Các cột dùng để tính chỉ số', ['Cột', 'Kiểu', 'Ý nghĩa'], [
        ['step', 'INT', 'Giờ mô phỏng, bắt đầu từ 1'],
        ['type', 'STRING', 'CASH_IN, CASH_OUT, DEBIT, PAYMENT, TRANSFER'],
        ['amount', 'DECIMAL(20,2)', 'Số tiền giao dịch'],
        ['nameOrig, nameDest', 'STRING', 'Mã tài khoản gửi và nhận'],
        ['isFraud', 'INT', 'Nhãn gian lận, 0 hoặc 1']], [4, 3.6, 8.4])
    r.p('Năm cột còn lại là bốn cột số dư trước và sau giao dịch, cùng cờ isFlaggedFraud. Silver giữ nguyên chúng, nhưng chưa '
        'chỉ số nào dùng tới.')
    r.h('Đối chiếu với 5V', 2)
    r.p('Một máy tính cá nhân xử lý được 493,5 MB, nên xét riêng dung lượng (volume) thì PaySim chưa phải dữ liệu lớn. Nguồn là '
        'file tĩnh (velocity) và chỉ có một bảng có cấu trúc (variety). Chữ V mà nhóm phải lo nhiều nhất là độ tin cậy '
        f'(veracity). Với {vn(run["fraud_count"])} vụ trên hơn sáu triệu dòng, mất hay đếm trùng vài chục dòng gian lận đã đủ '
        'làm lệch chỉ số của một ngày. Giá trị (value) của dữ liệu nằm ở việc thu hẹp số giao dịch phải xem, có số liệu ở mục 9.')
    r.h('Chất lượng đo được', 2)
    r.p('Dữ liệu không có giá trị null và không dòng nào vi phạm quy tắc. Điều bất tiện là PaySim không có mã giao dịch, nên nhóm '
        'phải tìm một tổ hợp cột làm khóa. Cột nameOrig có 9.298 giá trị lặp. Ghép thêm step thì còn 47 cặp trùng, và phải đến '
        'bộ ba (step, nameOrig, nameDest) mới duy nhất. Dữ liệu cũng có 16 giao dịch với số tiền bằng 0. Nhóm giữ lại vì cả 16 '
        'đều mang nhãn gian lận, bỏ đi thì số vụ sẽ thiếu.')

    # 3
    r.h('3. Kiến trúc')
    r.figure('cp7_kien_truc.png', 'Kiến trúc đã triển khai')
    r.p('Hình 1 chỉ vẽ những phần đã có code và đã chạy. Người dùng gõ một lệnh, src/run_pipeline.py lần lượt đọc cấu hình, nạp '
        'dữ liệu, xác minh Bronze, khởi động Spark, ghi Silver và Gold, lấy dấu vân tay nội dung, chạy thử hai truy vấn rồi '
        'công bố kết quả.')
    r.p(f'Bước công bố quyết định người dùng nhìn thấy gì. Mỗi lần chạy ghi vào một thư mục mới, còn file latest.json cho biết '
        f'thư mục nào đang được phục vụ. File này chỉ đổi khi cả {d["quality"]["checks_total"]} kiểm tra đều đạt. Nhóm ghi ra '
        'file tạm rồi thay bằng os.replace để người đọc không gặp file ghi dở. Khi một kiểm tra sai, chương trình trả mã lỗi 1 '
        'và người dùng tiếp tục đọc bản cũ.')
    r.table('Các lựa chọn chính và đánh đổi', ['Lựa chọn', 'Lý do', 'Cái giá phải trả'], [
        ['Batch', 'Câu hỏi theo ngày, nguồn là file tĩnh; chạy lại cho kết quả giống hệt',
         'Không báo được gian lận khi giao dịch vừa phát sinh'],
        ['Spark', 'Mô hình xử lý phân tán, có đường mở rộng sang cluster',
         'Tốn thời gian khởi động; với 500 MB, công cụ đơn máy như DuckDB hay pandas là đủ'],
        ['Parquet theo ngày', 'Truy vấn lọc theo ngày, chỉ đọc vài cột', 'File nhỏ và không đều giữa các ngày'],
        ['Thư mục mới mỗi lần chạy', 'Bản lỗi không làm hỏng bản đang phục vụ', 'Tốn khoảng 255 MB mỗi lần, phải dọn tay'],
        ['Spark SQL qua dòng lệnh', 'Gold chỉ 152 dòng, một nhóm người dùng', 'Chưa có giao diện web hay API']],
        [3.4, 6.6, 6])

    # 4
    r.h('4. Nạp dữ liệu và xử lý')
    r.h('Nạp dữ liệu', 2)
    r.p('Trước khi nhận file, src/ingest_paysim.py kiểm ba điều: file có tồn tại không, có đủ 11 cột không, và SHA-256 có trùng '
        'với giá trị trong metadata/source.json không. File đạt được chép nguyên trạng vào Bronze. Đi kèm là manifest ghi mã lần '
        'chạy, thời điểm nạp, dung lượng và mã băm. Nếu Bronze đã có đúng bản này, script báo SKIPPED_DUPLICATE và không chép nữa.')
    r.p('Cách làm này chạy ổn trên máy đầu tiên nhưng hỏng trên máy thứ hai. Manifest lưu trong Git trỏ tới đường dẫn dữ liệu của '
        'máy đầu, máy kia không có file ở đó nên pipeline dừng ở bước xác minh Bronze. Sau khi sửa, script kiểm file có thật rồi '
        'mới giữ con trỏ. Tình huống này nay là một phần của bài kiểm thử T06.')
    r.h('Từ Bronze sang Silver', 2)
    r.p('Spark đọc CSV theo schema khai báo sẵn, ở chế độ FAILFAST: gặp chữ trong cột tiền là job dừng, giá trị sai không bị âm '
        'thầm đổi thành null. Tiếp đó, pipeline cắt khoảng trắng ở ba cột chữ, viết hoa tên loại giao dịch, rồi xét từng dòng '
        'theo bảy quy tắc trong Bảng 5.')
    r.table('Bảy quy tắc chất lượng', ['Mã lý do', 'Điều kiện bị loại', 'Số dòng lỗi trong dữ liệu mẫu'], [
        ['null_value', 'Có cột bất kỳ bị null', 2], ['blank_text', 'type, nameOrig hoặc nameDest rỗng', 1],
        ['step_below_1', 'step nhỏ hơn 1', 1], ['negative_amount', 'Số tiền âm', 1],
        ['bad_flag', 'isFraud hoặc isFlaggedFraud khác 0 và 1', 1], ['unknown_type', 'Loại giao dịch không có trong danh mục', 1],
        ['duplicate_key', 'Trùng (step, nameOrig, nameDest)', 2]], [3.8, 7.6, 4.6], numbers=(2,))
    r.p('Dòng vi phạm sang bảng rejects kèm lý do. Khi khóa bị trùng, mọi bản đều bị tách ra, vì dữ liệu không cho biết bản nào '
        'đúng. PaySim quá sạch để thử các quy tắc này: chạy trên toàn bộ dữ liệu, rejects vẫn trống. Nhóm phải tự viết chín dòng '
        'lỗi, phủ đủ bảy quy tắc, để kiểm tra chúng có bắt được lỗi hay không.')
    r.h('Từ Silver sang Gold', 2)
    r.p('Một dòng Gold ứng với một ngày và một loại giao dịch, gồm số giao dịch, tổng tiền, tiền trung bình, số vụ, tiền và tỷ lệ '
        'gian lận. Khi gộp nhiều ngày, phải lấy tổng số vụ chia cho tổng số giao dịch. Lấy trung bình cột tỷ lệ sẽ sai, vì ngày 1 '
        f'có {vn(days[1][0])} giao dịch còn ngày 31 chỉ có {days[31][0]}.')
    r.p('Pipeline tổng hợp trước rồi mới nối bảng tên loại. Thứ tự này phòng một lỗi khó thấy: nếu nối trước mà bảng tên lỡ có '
        'khóa trùng, mỗi giao dịch sẽ bị nhân lên và tổng tiền tăng theo mà job không báo gì. Khóa của bảng tên vẫn được kiểm là '
        'duy nhất trước khi nối. Bảng chỉ có năm dòng nên Spark gửi nó tới mọi phân vùng (broadcast join), khỏi xáo trộn bảng '
        f'lớn. Ở Checkpoint 3, nhóm còn nối trên dữ liệu chi tiết và đếm được {n} dòng cả trước lẫn sau.')
    r.table(f'Đối soát số dòng và tổng tiền, lần chạy {run["run_id"]}', ['Đại lượng', 'Giá trị'], [
        ['Dòng đầu vào', n], ['Dòng được nhận vào Silver', vn(run['rows_accepted'])],
        ['Dòng bị loại', vn(run['rows_rejected'])], ['Dòng Gold', run['gold_rows']],
        ['Tổng tiền, Silver và Gold bằng nhau', vn(float(run['total_amount']), 2)],
        ['Số vụ gian lận', vn(run['fraud_count'])], ['Tiền gian lận', vn(float(run['fraud_amount']), 2)]],
        [9, 6], numbers=(1,))
    r.p('Gold có 152 dòng, ít hơn 31 × 5 = 155, vì có ba cặp ngày và loại không phát sinh giao dịch.')
    r.p('Dữ liệu phải xáo trộn giữa các phân vùng (shuffle) ở ba chỗ: đếm khóa trùng, chia lại theo ngày khi ghi Silver, và gom '
        'nhóm ra Gold. Gom nhóm khá rẻ, vì Spark cộng dồn trong từng phân vùng trước rồi mới gửi kết quả đi. Đếm khóa trùng thì '
        'phải gửi khóa của cả 6,36 triệu giao dịch. Nhóm dự đoán bước này sẽ nghẽn trước tiên khi dữ liệu lớn lên.')

    # 5
    disk = run['silver_disk']
    r.h('5. Lưu trữ và phục vụ truy vấn')
    r.table('Ba tầng lưu trữ', ['Tầng', 'Nội dung', 'Định dạng', 'Kích thước'], [
        ['Bronze', 'File gốc và manifest, không sửa', 'CSV', f'{vn(run["input_bytes"] / 1e6, 1)} MB, 1 file'],
        ['Silver', '1 dòng = 1 giao dịch hợp lệ', 'Parquet Snappy, chia theo day_index',
         f'{vn(disk["bytes"] / 1e6, 1)} MB, {disk["files"]} file'],
        ['Gold', '1 dòng = 1 ngày × 1 loại', 'Parquet Snappy',
         f'{vn(run["gold_disk"]["bytes"] / 1e3, 1)} KB, {run["gold_disk"]["files"]} file']], [2.2, 5.4, 4.6, 3.8])
    r.p('Parquet lưu theo cột và giữ luôn schema của dữ liệu [3], nên truy vấn chỉ cần đọc vài cột nó dùng. Silver chia thư mục '
        'theo day_index, cột mà người dùng hay lọc và chỉ có 31 giá trị. Nếu chia theo nameOrig, hơn 6 triệu tài khoản sẽ sinh ra '
        'hàng triệu file nhỏ. Cách chia theo ngày cũng có nhược điểm: ngày nhỏ nhất có 272 dòng, ngày lớn nhất 574.255 dòng, nên '
        'kích thước file rất lệch. Nhóm ghi mỗi ngày đúng một file để số file không tăng thêm.')
    r.p('Phần truy vấn là hai câu SQL trong thư mục sql, chạy bằng src/serve.py. Một câu so các loại giao dịch trong ngày được '
        'chọn, câu kia liệt kê năm ngày thiệt hại nhiều nhất. Trước khi công bố, pipeline chạy cả hai câu trên Gold và trên bộ '
        'chỉ số tính lại từ Silver; kết quả lệch nhau thì không công bố.')
    r.code(['python src/serve.py --day 17', 'python src/serve.py --top-days'])
    r.table('Kết quả truy vấn ngày 17', ['Loại giao dịch', 'Số giao dịch', 'Số vụ gian lận', 'Tiền gian lận', 'Tỷ lệ (%)'],
            [[x['type_name_vi'], vn(x['txn_count']), vn(x['fraud_count']), vn(x['fraud_amount'], 2),
              vn(x['fraud_rate_pct'], 3)] for x in risk], [3.4, 3, 3.2, 3.9, 2.5], numbers=(1, 2, 3, 4))
    a, b = risk[0], risk[1]
    r.p(f'Trong ngày 17, chuyển tiền và rút tiền cùng có {a["fraud_count"]} vụ và số tiền thiệt hại gần bằng nhau. Khác biệt nằm '
        f'ở mẫu số: số giao dịch rút tiền gấp {vn(int(b["txn_count"]) / int(a["txn_count"]), 1)} lần chuyển tiền, nên tìm một vụ '
        'gian lận trong nhóm rút tiền tốn công hơn.')

    # 6
    r.h('6. Hiệu năng')
    r.p('Nhóm đo ba thay đổi, mỗi thay đổi ở một phạm vi: một bước kiểm tra, một truy vấn, và cả pipeline. Trong mỗi phép đo, hai '
        'bên dùng cùng dữ liệu và cùng máy, bỏ một lần khởi động rồi chạy xen kẽ. Thời gian tính đến khi Spark ghi xong file hoặc '
        'trả kết quả về. Các mức cải thiện trong Bảng 9 khác phạm vi và khác máy, không nhân hay cộng với nhau được.')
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
    r.p('Bản cũ tìm dòng trùng bằng cách gom nhóm theo cả 11 cột, nên toàn bộ nội dung bảng phải đi qua shuffle. Bản mới băm 11 cột '
        'thành một số 64 bit và gom nhóm theo số đó. Mã băm nào xuất hiện hơn một lần mới được so lại đủ 11 cột, vì hai dòng khác '
        'nhau vẫn có thể trùng mã băm. Shuffle giảm từ 413,8 xuống 67,6 MiB, dữ liệu tràn ra đĩa giảm từ 815,2 xuống 217,0 MiB. '
        'Trung vị giảm 19,2 giây, trong khi các lần đo của bản cũ chênh nhau nhiều nhất 13,2 giây, nên nhóm coi đây là cải thiện thật.')
    r.h('Định dạng lưu trữ (Checkpoint 5)', 2)
    r.p('Mức giảm lớn nhất đến từ việc bỏ CSV. Để lấy số liệu một ngày, Spark phải đọc hết 528,4 MiB CSV; với Parquet chia theo '
        'ngày, nó mở đúng một thư mục và đọc 2,7 MiB. Con số 5,47 lần thì cần dè dặt: một phiên đo khác, năm vòng, chỉ cho 4,74 '
        'lần. Chiều cải thiện giống nhau ở cả hai phiên, còn độ lớn thay đổi theo trạng thái máy.')
    r.p('Riêng việc chia theo ngày chưa chứng minh được là giúp truy vấn này nhanh hơn. Parquet không chia mất 0,255 giây, bản chia '
        'mất 0,246 giây, và khoảng đo của hai bên chồng nhau. Lợi ích đo được là lượng đọc, giảm từ 12,8 xuống 2,7 MiB.')
    r.h('Cả pipeline (Checkpoint 6 và 7)', 2)
    r.figure('cp7_benchmark_pipeline.png', 'Năm vòng đo xen kẽ của cả pipeline, Checkpoint 6', 14.5)
    r.p('Bản cũ đọc và phân loại CSV hai lần, một lần để ghi Silver và một lần để ghi rejects. Bản mới giữ bảng đã phân loại trong '
        f'bộ nhớ nên chỉ làm một lần. Ở Checkpoint 6, bản mới nhanh hơn trong cả năm vòng, nhưng trung vị chỉ giảm từ '
        f'{vn(total["baseline"]["median"], 1)} xuống {vn(total["optimized"]["median"], 1)} giây.')
    if confirm:
        b, o = again['baseline'], again['optimized']
        faster = sum(y < x for x, y in zip(b['runs'], o['runs']))
        r.p(f'Mức giảm nhỏ như vậy cần đo lại. Trên đúng bản code nộp, mỗi bên {confirm["runs_per_variant"]} lần, bản cũ có trung vị '
            f'{vn(b["median"], 1)} giây (từ {vn(b["min"], 1)} đến {vn(b["max"], 1)}), bản mới {vn(o["median"], 1)} giây (từ '
            f'{vn(o["min"], 1)} đến {vn(o["max"], 1)}), và bản mới chỉ nhanh hơn ở {faster} trên {len(b["runs"])} vòng. ' + (
                'Chênh lệch này nhỏ hơn nhiều so với dao động của máy, nên nhóm rút lại nhận định ở Checkpoint 6 rằng cả pipeline '
                'đã nhanh hơn. Thay đổi vẫn được giữ vì nội dung Silver và Gold của mọi lần chạy đều giống hệt nhau.'
                if again['ranges_overlap'] else 'Khoảng đo của hai bên không chồng nhau.'))
    r.p(f'CP5 đến CP7 đo trên máy {env["logical_cpus"]} CPU logic, Spark {env["spark"]} chế độ {env["master"]}, driver '
        f'{env["driver_memory"]}, Python {env["python"]}, Java {env["java"]}. CP4 đo trên một máy khác, 8 CPU logic và 7,8 GiB RAM. '
        'Bộ đệm của hệ điều hành đã ấm trong mọi phép đo. Các số này mô tả một máy, chưa nói được gì về cluster.')

    # 7
    r.h('7. Kiểm thử và phục hồi')
    session = tests[0]['evidence'].split(';')[0].rsplit('/', 1)[0]
    r.p(f'Bộ kiểm thử tests/test_e2e.py gọi đúng những lệnh người dùng gõ. T01 đến T06 chạy trên 17 giao dịch nhóm tự viết, 8 dòng '
        f'đúng và 9 dòng lỗi, với đáp án tính tay. Hai bài có đuôi full chạy trên PaySim đầy đủ. Bản nộp đạt {passed}/{len(tests)}, '
        f'log nằm ở {session}.')
    status = {t['test_id']: t['status'] for t in tests}
    r.table('Kết quả kiểm thử trên bản nộp', ['Mã', 'Mong đợi', 'Thực đo', 'Kết quả'], [[*x, status[x[0]]] for x in (
        ('T01', 'Gold và hai truy vấn bằng kết quả tính tay', 'Khớp, tổng tiền 2.851,10'),
        ('T02', '9 dòng lỗi bị loại đúng lý do; sai kiểu thì dừng', '9/9 đúng; sai kiểu: exit 1 ở bước build'),
        ('T03', '17 = 8 + 9; tổng tiền các tầng bằng nhau', '2.851,10 ở Silver và Gold; gian lận 1.400,60'),
        ('T04', 'Chạy lần hai không thêm bản gốc, bảng giống hệt', 'SKIPPED_DUPLICATE; ba bảng giống hệt'),
        ('T05', 'Bốn lỗi đều bị chặn, bản đang phục vụ không đổi', '4/4 exit 1; bản đang phục vụ không đổi'),
        ('T06', 'Khôi phục đầu vào, chạy lại giống T01', 'Exit 0, giống hệt T01'),
        ('T03-full', '152 nhóm khớp bản tính lại không dùng Spark', '0 nhóm lệch'),
        ('T04-full', 'Hai lần chạy PaySim giống hệt', 'Silver, Gold, rejects giống hệt'))], [2, 6, 5.8, 2.2], size=10.5)
    r.p('Về tính đúng, nhóm dựa nhiều nhất vào T03-full. Bài này đọc lại CSV gốc bằng thư viện csv của Python, cộng tiền bằng số '
        'nguyên theo đơn vị xu, rồi so bốn chỉ số của từng nhóm trong 152 nhóm. Phần tính lại không dùng Spark, nên một lỗi logic '
        'trong các phép biến đổi Spark khó xuất hiện giống hệt ở cả hai bên.')
    r.p('T05 cố ý gây bốn lỗi: xóa file đầu vào, làm hỏng file cấu hình, sửa một số tiền, và khai sai tổng tiền mong đợi. Lỗi thứ '
        'tư khó xử lý nhất vì chỉ lộ ra khi Silver và Gold đã ghi xong. Sau bốn lỗi, nhóm băm lại latest.json cùng các file đang '
        'phục vụ và mã băm không đổi.')
    r.p('Muốn phục hồi thì sửa nguyên nhân rồi chạy lại lệnh cũ. Nhóm chưa thử tắt máy giữa chừng, và trên một máy cũng không thử '
        'được trường hợp mất worker.')

    # 8
    fast, slow = min(good, key=lambda x: x['runtime_sec']), max(good, key=lambda x: x['runtime_sec'])
    fs, ss = fast['stages_sec'], slow['stages_sec']
    r.h('8. Vận hành và giám sát')
    r.p('Mỗi lần chạy, kể cả lần lỗi, để lại một dòng trong logs/pipeline_runs.jsonl: mã lần chạy, mã băm của code và dữ liệu, số '
        'dòng nhận và loại, thời gian từng bước, trạng thái, bước lỗi cùng lý do. Lệnh python src/run_pipeline.py --status in ra '
        'mười lần gần nhất. Khi job hỏng, tên bước lỗi cho biết nên xem cấu hình, file nguồn hay dữ liệu trước.')
    r.table('Thời gian các lần chạy PaySim đầy đủ', ['Lần chạy', 'Cả pipeline (s)', 'Bước build (s)', 'Trạng thái'],
            [[x['run_id'], vn(x['runtime_sec'], 1), vn(x['stages_sec']['build'], 1), x['status']] for x in good],
            [6.6, 3.2, 3.2, 3], numbers=(1, 2))
    r.p(f'Nhật ký cũng cho thấy một điều chưa ổn. Cùng dữ liệu, {len(good)} lần chạy trong Bảng 11 mất từ {vn(min(times), 1)} đến '
        f'{vn(max(times), 1)} giây, trung vị {vn(median(times), 1)} giây. So lần nhanh nhất với lần chậm nhất, build tăng từ '
        f'{vn(fs["build"], 1)} lên {vn(ss["build"], 1)} giây, và bước nạp, chủ yếu là băm file và không dùng Spark, cũng tăng từ '
        f'{vn(fs["ingest"], 2)} lên {vn(ss["ingest"], 2)} giây. Một bước không dùng Spark cũng chậm đi gần gấp đôi, nên nhóm nghi '
        'tốc độ chung của máy hơn là code Spark.')
    r.p('Nguyên nhân cụ thể thì chưa rõ. Nhóm ghi RAM trống trong phiên đo ngày 28/12 và không thấy vòng chậm đi cùng với thiếu RAM. '
        'Chế độ nguồn, nhiệt độ và ứng dụng chạy nền chưa được kiểm tra.')

    # 9
    top = d['top'][0]
    rate = lambda v: v[1] * 100 / v[0]
    r.h('9. Kết quả nghiệp vụ')
    r.table('Gian lận theo loại giao dịch, cả 31 ngày',
            ['Loại giao dịch', 'Số giao dịch', 'Số vụ gian lận', 'Tiền gian lận', 'Tỷ lệ (%)'],
            [[name, vn(v[0]), vn(v[1]), vn(v[2], 2), vn(rate(v), 3)]
             for name, v in sorted(types.items(), key=lambda x: (-x[1][2], -x[1][0]))], [3.4, 3, 3.2, 4.2, 2.3],
            numbers=(1, 2, 3, 4))
    r.p(f'Chuyển tiền và rút tiền chiếm {share}% số giao dịch và chứa mọi vụ gian lận. Trong bộ dữ liệu này, chuyên viên bỏ qua ba '
        'loại còn lại, tức hơn một nửa số giao dịch, mà không sót vụ nào. Nếu chỉ đủ người cho một loại, nên bắt đầu từ chuyển '
        f'tiền: số vụ gần bằng rút tiền ({vn(transfer[1])} so với {vn(cash_out[1])}) nhưng tỷ lệ gian lận cao gấp '
        f'{vn(rate(transfer) / rate(cash_out), 1)} lần.')
    r.figure('cp7_gian_lan_theo_ngay.png', 'Tiền gian lận theo ngày mô phỏng, tính từ bảng Gold', 15)
    r.p(f'Ngày {top["day_index"]} thiệt hại nhiều nhất, {vn(float(top["fraud_amount"]) / 1e6, 1)} triệu với {top["fraud_count"]} '
        f'vụ. Điều lạ là số vụ gần như không phụ thuộc vào lượng giao dịch. Ngày 1 có {vn(days[1][0])} giao dịch và {days[1][1]} vụ; '
        f'ngày 3 chỉ có {vn(days[3][0])} giao dịch nhưng tới {days[3][1]} vụ; ngày 31 có {days[31][0]} giao dịch và tất cả đều là '
        'gian lận. Khó có dịch vụ thật nào như vậy. Nhóm xem đây là dấu vết của trình mô phỏng, và vì thế không đề nghị dùng các tỷ '
        'lệ này cho một ngân hàng thật.')

    # 10
    r.h('10. Giới hạn và hướng phát triển')
    r.p('Hệ thống đếm các vụ đã có nhãn isFraud, chưa dự đoán được giao dịch mới có gian lận hay không. Nó chạy trên một máy, mỗi lúc '
        'chỉ một tiến trình được ghi, và chưa thử trên cluster. Khâu vận hành còn hai việc làm tay: mỗi bản dữ liệu mới phải sửa mã '
        'băm và số đối soát trong file cấu hình, còn các bản build cũ, khoảng 255 MB mỗi bản, phải tự xóa.')
    r.h('Nếu dữ liệu tăng 100 lần', 2)
    r.p('Phần này nhóm suy ra theo tỷ lệ, chưa đo. CSV sẽ vào khoảng 50 GB và Silver khoảng 25 GB. Chỗ cần xem trước là bước đếm '
        'khóa trùng, vì khóa của mọi giao dịch đều qua shuffle và dễ tràn ra đĩa. Kế đến là đọc CSV, nên đề nghị bên cấp dữ liệu gửi '
        'Parquet chia nhiều file. Chia theo ngày vẫn hợp lý, nhưng ngày lớn nhất sẽ khoảng 2,3 GB và phải tách thành các file 128 đến '
        '512 MB. Bài đối chiếu bằng Python thuần chạy tuần tự, khi đó chỉ nên chạy trên mẫu.')
    r.h('Nếu cần kết quả sau vài giây', 2)
    r.p('Nguồn phải đổi sang luồng event, chẳng hạn Kafka, và phần xử lý chuyển sang Structured Streaming có checkpoint. Schema Silver '
        'và sáu quy tắc xét từng dòng dùng lại được. Quy tắc khóa trùng phải giới hạn trong một khoảng thời gian, vì không thể giữ mọi '
        'khóa mãi trong bộ nhớ. Khó nhất là đối soát tổng tiền: cách làm hiện nay cần một điểm kết thúc, còn luồng thì không có.')

    # 11
    r.h('11. Thay đổi từ Checkpoint 1 đến 7')
    r.table('Quyết định thay đổi qua từng checkpoint', ['Checkpoint', 'Kết quả', 'Điều nhóm thay đổi'], [
        ['1–2', 'Môi trường, nạp dữ liệu, manifest', 'Nhận diện dữ liệu theo SHA-256, chạy lại không sinh bản sao'],
        ['3', 'Pipeline Spark, 152 nhóm chỉ số', 'Đọc dữ liệu qua manifest thay cho đường dẫn cố định'],
        ['4', 'Đo và tối ưu bước đếm trùng', 'Chỉ kết luận nhanh hơn khi mức giảm lớn hơn dao động'],
        ['5', 'Silver, Gold dạng Parquet', 'Tổng hợp trước rồi mới nối bảng tên loại'],
        ['6', 'Một lệnh chạy cả pipeline, 8 bài kiểm thử', 'Chỉ công bố khi mọi kiểm tra đạt; sửa lỗi lộ ra trên máy thứ hai'],
        ['7', 'Kiểm thử và đo lại trên bản nộp', 'Rút lại kết luận tăng tốc của CP6; đổi tên đề tài']], [2.4, 5.6, 8])

    # 12
    r.h('12. Đóng góp của thành viên')
    r.table('Phân công và minh chứng', ['Thành viên', 'Phần phụ trách', 'Minh chứng trong repo'], [
        ['Hoàng Thị Diệu Hương', 'Pipeline Spark CP3, công cụ đo và tối ưu CP4, tổng hợp tài liệu',
         'Commit 69bfe00, 1c4e2d5, cd5105e; reports/checkpoint2–4.md'],
        ['Nguyễn Thị Hằng My', 'Schema, các phép biến đổi, quy tắc chất lượng', 'Phụ trách bài kiểm thử T02'],
        ['Nguyễn Hoàng Dương', 'Môi trường, nạp dữ liệu, kiểm manifest, chạy lại',
         'Commit 694f102, eccd48e, f3cbc2b; phụ trách T04, T05'],
        ['Thân Văn Dũng', 'Lưu trữ và truy vấn CP5, pipeline một lệnh và kiểm thử CP6',
         'Commit 42d9bbd, d094374, 5effb2b; phụ trách T03, T06']], [4, 6.2, 5.8])
    r.p('Chi tiết từng người nằm trong file reports/dong-gop-ca-nhan.md.')

    # 13
    r.h('13. Kết luận')
    r.p('Hai lần kiểm tra lại đã làm thay đổi đồ án. Chạy trên máy thứ hai lộ ra lỗi manifest mà máy đầu không thể gặp. Đo lại trên '
        'bản nộp thì mất luôn kết luận tăng tốc của Checkpoint 6. Nếu dừng ở lần chạy đầu tiên, báo cáo này sẽ chứa một kết luận '
        'không đứng vững và một pipeline chưa chắc chạy được trên máy khác.')
    r.p('Việc nên làm tiếp là bỏ khâu sửa tay mã băm và số đối soát, vì chừng nào còn khâu đó thì hệ thống chưa thể tự nhận dữ liệu '
        'mới mỗi ngày. Nguồn event và cảnh báo sớm nên đến sau. Còn câu hỏi chuyển tiền có thật sự rủi ro hơn rút tiền hay không thì '
        'PaySim không trả lời được; cần chạy lại pipeline này trên dữ liệu giao dịch thật.')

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
                ['Benchmark CP5, phiên đối chiếu', 'evidence/checkpoint5/bench_20261216T161507Z'],
                ['Benchmark CP6', 'evidence/checkpoint6/bench_20261218T010146Z']]
    if confirm:
        evidence.append(['Benchmark đo lại CP7', d['confirm_dir'].relative_to(ROOT).as_posix()])
    evidence += [['RAM trong phiên 28/12', 'evidence/checkpoint7/tai_nguyen_may.csv'],
                 ['Physical plan', 'evidence/checkpoint5/bench_20261216T162000Z/plan_*.txt'],
                 ['Chạy trên máy thứ hai', 'evidence/checkpoint6/tests/may_thu_hai_*.txt'],
                 ['Lỗi và rủi ro', 'reports/issue-log.md']]
    r.table('Bản đồ minh chứng', ['Nội dung', 'Đường dẫn'], evidence, [5, 11], size=10.5)
    r.h('Tài liệu tham khảo')
    for text in (
            '[1] E. Lopez-Rojas. Synthetic Financial Datasets For Fraud Detection. Kaggle. '
            'https://www.kaggle.com/datasets/ealaxi/paysim1',
            '[2] E. A. Lopez-Rojas, A. Elmir, S. Axelsson. PaySim: A financial mobile money simulator for fraud detection. '
            'The 28th European Modeling and Simulation Symposium (EMSS), Larnaca, Cyprus, 2016, tr. 249–255. '
            'https://www.msc-les.org/proceedings/emss/2016/EMSS2016_249.pdf',
            '[3] Apache Spark. Parquet Files. Spark 3.5.9 Documentation. '
            'https://spark.apache.org/docs/3.5.9/sql-data-sources-parquet.html'):
        r.p(text, WD_ALIGN_PARAGRAPH.LEFT)
    r.doc.core_properties.title, r.doc.core_properties.author = TITLE, 'Nhóm 3'
    r.doc.save(OUT)
    print('->', OUT.relative_to(ROOT).as_posix())
    if not all(m['mssv'] for m in d['members']):
        print('CHÚ Ý: chưa có MSSV. Điền reports/thanh_vien.json rồi chạy lại.')


if __name__ == '__main__':
    main()
