"""Điền 10 slide bảo vệ (Checkpoint 7) từ template của môn. Số đo đọc từ evidence, không gõ tay.

    python reports/build_checkpoint7_figures.py   # vẽ hình trước, cần matplotlib
    python reports/build_checkpoint7_pptx.py      # cần python-pptx
    -> reports/BigData_DoAn7_Final_Report_Nhom3.pptx
"""
from pptx import Presentation
from pptx.enum.shapes import MSO_SHAPE
from pptx.enum.text import MSO_ANCHOR, PP_ALIGN
from pptx.util import Inches

from build_checkpoint5_pptx import BROWN, GREY, NAVY, ROOT, TEAL, WHITE, box, table, vn, write
from build_checkpoint6_pptx import solid
from checkpoint7_data import REPO, TAG, TITLE, collect, member_line

TEMPLATE = ROOT / 'reports' / 'BigData_DoAn7_Final_Report_Template.pptx'
OUT = ROOT / 'reports' / 'BigData_DoAn7_Final_Report_Nhom3.pptx'
FIGURES = ROOT / 'reports' / 'figures'


def fill(slide, subtitle, notes, cards, title=None, top=2.15, bottom=6.7, x=0.68, width=11.95, label=2.1, size=16):
    """Điền thẻ hàng của template theo thứ tự; cards: (nhãn, [đoạn]) hoặc None để bỏ thẻ. Chia đều chiều cao."""
    shapes = list(slide.shapes)
    if title:
        write(shapes[3].text_frame, [(title, '')], size=30)
    shapes[3].top, shapes[3].height = Inches(0.62), Inches(0.75)
    shapes[4].top, shapes[4].height = Inches(1.4), Inches(0.6)
    write(shapes[4].text_frame, subtitle if isinstance(subtitle, list) else [subtitle], size=16, color=GREY, space=2)
    slide.notes_slide.notes_text_frame.text = notes.strip()
    groups = [shapes[i:i + 3] for i in range(5, len(shapes) - 3, 3)]
    assert len(cards) <= len(groups), 'Template không đủ thẻ'
    used = [(g, c) for g, c in zip(groups, cards) if c]
    for group in [g for g, c in zip(groups, cards) if not c] + groups[len(cards):]:
        for shape in group:
            shape._element.getparent().remove(shape._element)
    step = (bottom - top + 0.1) / max(len(used), 1)
    for i, ((back, name, body), (text, items)) in enumerate(used):
        for shape, left, wide in ((back, x, width), (name, x + 0.15, label), (body, x + 0.2 + label, width - label - 0.35)):
            shape.left, shape.top, shape.width, shape.height = (
                Inches(v) for v in (left, top + i * step, wide, step - 0.1))
        write(name.text_frame, [(text, '')], size=size, space=0)
        name.text_frame.paragraphs[0].runs[0].font.color.rgb = TEAL
        write(body.text_frame, items, size=size, space=3)
        name.text_frame.vertical_anchor = body.text_frame.vertical_anchor = MSO_ANCHOR.MIDDLE


def main():
    d = collect()
    run, risk, tests, types = d['run'], d['risk'], d['tests'], d['types']
    n = vn(run['rows_in'])
    passed = sum(t['status'] == 'PASS' for t in tests)
    money = float(run['fraud_amount'])
    risky = types['Chuyển tiền'][0] + types['Rút tiền'][0]
    assert types['Chuyển tiền'][1] + types['Rút tiền'][1] == run['fraud_count']
    share = risky / run['rows_in'] * 100
    prs = Presentation(TEMPLATE)
    s = list(prs.slides)

    # 1. Đề tài
    fill(s[0], [f'Nhóm 3: {member_line(d["members"])}', f'{REPO}  |  tag {TAG}'], """
[Khoảng 20 giây]
Giới thiệu nhóm, đọc tên đề tài, nói ngay hệ thống xử lý theo lô.

Hỏi: Tên cũ có chữ "thời gian thực", sao giờ bỏ?
Đáp: Hệ thống nhóm làm là batch. Nhóm bỏ chữ đó để tên khớp với sản phẩm. Phần streaming chưa triển khai.
""", [('Bài toán', ['Mỗi ngày, loại giao dịch nào gây thiệt hại gian lận lớn nhất, để biết nên kiểm tra ở đâu trước?']),
      ('Sản phẩm', ['Pipeline Spark xử lý theo lô: từ file CSV đến bảng chỉ số theo ngày và loại giao dịch, truy vấn bằng Spark SQL.']),
      ('Người dùng', ['Chuyên viên giám sát rủi ro: chọn ngày, xem loại giao dịch cần ưu tiên và số tiền thiệt hại.'])],
         title=TITLE, top=2.45, bottom=6.4, size=18)

    # 2. Bài toán
    fill(s[1], 'Tiêu chí thành công: chạy bằng một lệnh, số khớp dữ liệu gốc, chạy lại không sai lệch', """
[Khoảng 30 giây]
Nói: Yêu cầu quan trọng nhất là số đúng. Nếu có lỗi thì người dùng phải thấy bản đúng trước đó, không thấy số sai.

Hỏi: Cập nhật sau 5 giây thì kiến trúc đổi gì?
Đáp: Cần nguồn event như Kafka, Structured Streaming có checkpoint, và khử trùng theo khóa giao dịch. Bảng Silver giữ được schema. Với nhu cầu theo ngày thì batch là đủ.
""", [('Vấn đề', [f'{n} giao dịch chỉ có {vn(run["fraud_count"])} vụ gian lận ({vn(run["fraud_count"] / run["rows_in"] * 100, 2)}%).',
                  'Không thể kiểm tra đều tay, cần biết ngày và loại giao dịch rủi ro nhất.']),
      ('Chức năng', ['Nạp dữ liệu có kiểm tra nguồn gốc; tách riêng dòng lỗi kèm lý do.',
                     'Tính số giao dịch, tổng tiền, số vụ và tiền gian lận; trả lời truy vấn theo ngày.']),
      ('Phi chức năng', [f'Quy mô {n} dòng trên một máy, chạy theo lô trong khoảng một đến hai phút.',
                         'Tổng tiền khớp tuyệt đối; lỗi thì dừng và giữ nguyên bản đang phục vụ.'])], size=17)

    # 3. Dữ liệu
    fill(s[2], f'PaySim (Kaggle ealaxi/paysim1, CC BY-SA 4.0): dữ liệu mô phỏng, {vn(run["input_bytes"] / 1e6, 1)} MB, '
         f'{n} dòng, 11 cột, 31 ngày', """
[Khoảng 30 giây]
Nói rõ đây là dữ liệu mô phỏng, không phải giao dịch thật.

Hỏi: Dữ liệu chưa tới 500 MB thì có phải Big Data không?
Đáp: Về dung lượng thì chưa, một máy vẫn xử lý được. Nhóm dùng Spark để thực hành thiết kế phân tán và nói rõ giới hạn này.
Hỏi: Vì sao không loại dòng nào?
Đáp: PaySim đáp ứng đủ quy tắc. Quy tắc được chứng minh bằng 9 dòng lỗi tự tạo, cả 9 bị loại đúng lý do.
""", [('Nguồn', [f'Cố định một snapshot theo SHA-256 {run["snapshot_sha256"][:12]}…; manifest ghi thời điểm nạp, dung lượng.',
                 'Schema khai báo trước, tiền dùng DECIMAL(20,2).']),
      ('5V', [('Volume: ', f'{n} dòng, vừa sức một máy.'), ('Veracity: ', 'gian lận rất hiếm, cần đối soát từng tổng.'),
              ('Velocity, Variety: ', 'file tĩnh chưa có luồng; một bảng có cấu trúc.')]),
      ('Chất lượng', ['0 null, 0 khóa trùng, 0 dòng bị loại. Giữ 16 giao dịch 0 đồng vì cả 16 đều là gian lận.']),
      ], size=17)

    # 4. Kiến trúc
    fill(s[3], 'Mọi ô trong sơ đồ đều là code đã chạy. Streaming, Kafka và cluster chưa triển khai', """
[Khoảng 45 giây]
Chỉ sơ đồ từ trái sang phải, dừng ở quality gate.

Hỏi: Vì sao Spark, khi nào không cần Spark?
Đáp: Với 500 MB thì pandas hay DuckDB là đủ và có thể nhanh hơn. Spark có ích khi dữ liệu vượt RAM một máy, vì cùng đoạn code có thể đưa lên cluster.
Hỏi: Dữ liệu tăng 100 lần thì nghẽn ở đâu?
Đáp: Trước hết là đọc CSV và bước shuffle để kiểm khóa trùng. Đây là suy luận, nhóm chưa đo.
""", [None, None,
      ('Quality gate', [f'Đủ {d["quality"]["checks_total"]} kiểm tra thì latest.json mới trỏ sang bản mới. '
                        'Sai một kiểm tra: exit 1, ghi log FAILED, bản cũ giữ nguyên.']),
      ('Đánh đổi', ['Batch dễ tái lập và dễ đối soát, đổi lại không báo được gian lận ngay lúc giao dịch phát sinh.'])],
         top=4.75, size=17)
    flow = [('Nguồn', ['PaySim CSV', f'{vn(run["input_bytes"] / 1e6, 1)} MB']),
            ('Bronze', ['Bản gốc + manifest', 'kiểm SHA-256, 11 cột']),
            ('Silver', ['7 quy tắc chất lượng', 'Parquet theo ngày']),
            ('Gold', [f'{run["gold_rows"]} dòng chỉ số', '1 ngày × 1 loại']),
            ('Serving', ['Spark SQL, serve.py', 'chuyên viên rủi ro'])]
    for i, (name, text) in enumerate(flow):
        x = 0.68 + i * 2.44
        head = s[3].shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(x), Inches(2.2), Inches(2.19), Inches(0.55))
        solid(head, BROWN if i == 0 else TEAL)
        write(head.text_frame, [name], size=18, color=WHITE, space=0)
        head.text_frame.paragraphs[0].alignment = PP_ALIGN.CENTER
        head.text_frame.paragraphs[0].runs[0].font.bold = True
        box(s[3], x - 0.05, 2.82, 2.4, 0.8, text, size=15, space=0)
        if i < 4:
            solid(s[3].shapes.add_shape(MSO_SHAPE.RIGHT_ARROW, Inches(x + 2.22), Inches(2.37), Inches(0.19),
                                        Inches(0.22)), GREY)
    box(s[3], 0.63, 3.8, 12.0, 0.8, [
        ('Dòng lỗi ', 'tách sang bảng rejects kèm lý do. Sai kiểu dữ liệu hoặc sai SHA-256 thì dừng cả job.'),
        ('Giám sát: ', 'mỗi lần chạy, kể cả lỗi, ghi một dòng vào logs/pipeline_runs.jsonl.')], size=16, space=3)

    # 5. Xử lý
    fill(s[4], f'{n} dòng vào = {vn(run["rows_accepted"])} nhận + {run["rows_rejected"]} loại, tổng hợp thành '
         f'{run["gold_rows"]} dòng Gold', """
[Khoảng 40 giây]
Quyết định kỹ thuật quan trọng: tổng hợp trước rồi mới join bảng tên loại.

Hỏi: Vì sao số dòng trước và sau join không đổi?
Đáp: Bảng tên loại có 5 dòng, khóa type duy nhất và được kiểm trước khi join, nên mỗi dòng khớp tối đa một dòng. Ở Checkpoint 3 nhóm join trên dữ liệu chi tiết và đếm được 6.362.620 dòng cả trước lẫn sau.
Hỏi: Vì sao là 152 mà không phải 31 × 5 = 155?
Đáp: Có 3 cặp ngày và loại không phát sinh giao dịch.
Hỏi: Shuffle ở đâu?
Đáp: Ở bước đếm khóa trùng, bước chia lại theo ngày khi ghi Silver, và bước groupBy ra Gold. Join với bảng 5 dòng dùng broadcast.
""", [('Ingestion', ['Kiểm 11 cột và SHA-256 trước khi nhận file. Gặp lại cùng snapshot thì bỏ qua, không tạo bản sao.']),
      ('Transform', ['Chuẩn hóa chữ, 7 quy tắc: null, rỗng, step < 1, tiền âm, cờ sai, loại lạ, khóa trùng.',
                     'Khóa giao dịch: (step, nameOrig, nameDest), vì PaySim không có mã giao dịch.']),
      ('Aggregation', ['groupBy ngày và loại, rồi mới broadcast join bảng 5 tên loại.',
                       ('Lý do: ', 'join sau khi tổng hợp thì không thể nhân dòng giao dịch, tránh đếm trùng tiền.')])],
         size=17)

    # 6. Lưu trữ và truy vấn
    disk = run['silver_disk']
    st = d['storage']
    fill(s[5], f'Silver: {disk["files"]} file Parquet, {vn(disk["bytes"] / 1e6, 1)} MB. Gold: 1 file, {run["gold_rows"]} dòng', """
[Phần trình bày khoảng 30 giây, demo 3 phút sau slide 10]
Demo:
1. python src/run_pipeline.py --config config/pipeline.fixture.json   (chạy trực tiếp, 17 dòng mẫu)
2. python src/serve.py --day 17   (truy vấn trực tiếp trên Gold PaySim đã build trước)
3. python src/run_pipeline.py --status

Hỏi: Vì sao partition theo ngày?
Đáp: Truy vấn lọc theo ngày và chỉ có 31 giá trị. Dùng nameOrig thì có hơn 6 triệu giá trị, sinh rất nhiều file nhỏ.
Hỏi: Vì sao không dùng NoSQL?
Đáp: Gold chỉ có 152 dòng, chưa có ứng dụng tra cứu liên tục.
""", [('Lưu trữ', ['Parquet Snappy: đọc theo cột, giữ kiểu dữ liệu.',
                   'Chia theo day_index, đúng cột người dùng lọc. Mỗi ngày một file.']),
      ('Truy vấn', ['sql/risk_by_type.sql: rủi ro theo loại trong một ngày.',
                    'sql/top_fraud_days.sql: 5 ngày thiệt hại nhiều nhất.']),
      ('Demo', ['python src/run_pipeline.py --config config/pipeline.fixture.json', 'python src/serve.py --day 17'])],
         width=6.45, label=1.15, size=15)
    box(s[5], 7.3, 2.1, 5.4, 0.7, [('Ngày 17, loại nào gây thiệt hại gian lận lớn nhất?', '')], size=16)
    table(s[5], 7.35, 2.75, [1.45, 1.15, 0.95, 1.73], [['Loại', 'Giao dịch', 'Gian lận', 'Tiền gian lận']] +
          [[r['type_name_vi'], vn(r['txn_count']), vn(r['fraud_count']), vn(r['fraud_amount'])] for r in risk],
          row_height=0.46, size=14, bold_rows=(1,))
    box(s[5], 7.3, 5.65, 5.4, 1.0, [
        ('Trả lời: ', f'{risk[0]["type_name_vi"].lower()}, ngay sau là {risk[1]["type_name_vi"].lower()}.'),
        'Đơn vị tiền của PaySim.'], size=15, space=3)

    # 7. Benchmark
    total = d['bench']['elapsed_seconds']
    confirm = d['confirm']
    lines = [['Phạm vi đo (số lần đo mỗi bên)', 'Trước (s)', 'Sau (s)', 'Speedup'],
             ['CP4: kiểm dòng trùng bằng hash (5)', '154,751', '135,565', '1,14×'],
             ['CP5: truy vấn 1 ngày, CSV → Parquet (9)', '1,347', '0,246', '5,47×'],
             ['CP6: cả pipeline, phân loại CSV 1 lần (5)', vn(total['baseline']['median'], 3),
              vn(total['optimized']['median'], 3), f'{vn(total["speedup"], 2)}×']]
    note = 'Nhóm đo lại CP6 trên bản chốt: chưa có phiên hợp lệ.'
    verdict = ''
    if confirm and 'elapsed_seconds' in confirm:
        again = confirm['elapsed_seconds']
        lines.append([f'CP6 đo lại trên bản chốt ({confirm["runs_per_variant"]})', vn(again['baseline']['median'], 3),
                      vn(again['optimized']['median'], 3), f'{vn(again["speedup"], 2)}×'])
        verdict = 'chồng nhau' if again['ranges_overlap'] else 'không chồng nhau'
        wins = sum(o < b for b, o in zip(again['baseline']['runs'], again['optimized']['runs']))
        note = f'Đo lại trên bản chốt: chỉ nhanh hơn ở {wins}/{confirm["runs_per_variant"]} vòng, khoảng đo {verdict}.'
    fill(s[6], 'Median, đơn vị giây. Ba phép đo khác phạm vi và khác máy nên không cộng dồn với nhau', f"""
[Khoảng 45 giây]
Nói thẳng: ở mức cả pipeline, chưa chứng minh được cải thiện. Kết quả rõ nhất là đổi định dạng lưu trữ cho truy vấn.

Hỏi: Vì sao đo lại chậm gấp đôi lần trước?
Đáp: Mọi bước cùng chậm, kể cả băm file không dùng Spark, nên là tốc độ chung của máy lúc đó. Vì vậy chỉ so các lần đo trong cùng một phiên.

Hỏi: Đo action nào, có warm-up không?
Đáp: CP6 đo từ ingest đến publish, mỗi lần một tiến trình mới. Mỗi bên có một lần warm-up bị loại, sau đó chạy xen kẽ và đảo thứ tự.
Hỏi: Plan thay đổi thế nào?
Đáp: CP4: khóa shuffle từ 11 cột còn một cột hash, shuffle write giảm 413,8 xuống 67,6 MiB. CP5: Spark dùng PartitionFilters, đọc 2,7 MiB, bản CSV đọc 528,4 MiB.
Hỏi: Có suy ra được cho cluster không?
Đáp: Không. Đây là kết quả trên một máy, OS cache ấm.
{note}
""", [('Điều kiện', ['Cùng dữ liệu, cùng máy trong mỗi phép đo; bỏ 1 lần warm-up mỗi bên; chạy xen kẽ. Kết quả hai bên giống hệt nhau.']),
      ('Vì sao nhanh', ['CP5: chỉ đọc 2,7 MiB, bản CSV phải đọc 528,4 MiB. CP4: shuffle giảm 83,7%.']),
      ('Giới hạn', [('Cả pipeline: chưa chứng minh được là nhanh hơn. ', note)])], top=4.7, size=15, label=1.7)
    table(s[6], 0.68, 2.1, [6.95, 1.75, 1.75, 1.5], lines, row_height=0.48, size=16)

    # 8. Kiểm thử
    fill(s[7], f'{passed}/{len(tests)} PASS trên bản chốt. T01–T06 dùng 17 dòng mẫu, kết quả mong đợi được tính tay', """
[Khoảng 45 giây]
Nhấn vào T05: lỗi lệch tổng xảy ra sau khi Gold đã ghi xong, bản đang phục vụ vẫn không đổi.

Hỏi: Đối chiếu Gold với dữ liệu gốc thế nào?
Đáp: Tính lại 152 nhóm từ CSV bằng Python thuần, không dùng Spark, 4 chỉ số mỗi nhóm, khớp hết.
Hỏi: Chạy 3 lần có trùng output không?
Đáp: Không. Mỗi lần ghi một thư mục mới, serving chỉ đọc bản mà latest.json trỏ tới. Cùng snapshot thì ingest bỏ qua.
Hỏi: Mất worker thì sao?
Đáp: Hệ thống chạy local nên chưa kiểm được. Test T05 chỉ mô phỏng lỗi đầu vào, cấu hình và lỗi sau khi ghi.
""", [None, None,
      ('Giám sát', [f'run_pipeline.py --status xem lịch sử: trạng thái, giây, số dòng, lỗi. Chi tiết: reports/test-results-checkpoint7.csv'])],
         top=6.0, bottom=6.75, label=1.4, size=14)
    status = {t['test_id']: t['status'] for t in tests}
    what = [('T01', 'Chạy bình thường', 'Gold và 2 truy vấn bằng kết quả tính tay'),
            ('T02', 'Chất lượng', '9/9 dòng lỗi bị loại đúng lý do; sai kiểu dữ liệu thì dừng'),
            ('T03', 'Đối soát', '17 = 8 nhận + 9 loại; tổng tiền Silver = Gold = 2.851,10'),
            ('T04', 'Chạy lại', 'Không nhân đôi dữ liệu; ba bảng giống hệt lần 1'),
            ('T05', 'Gây lỗi', '4/4 lỗi: exit 1, log rõ; bản đang phục vụ không đổi'),
            ('T06', 'Phục hồi', 'Khôi phục đầu vào, chạy lại, giống hệt T01'),
            ('T03-full', 'PaySim đầy đủ', '152 nhóm × 4 chỉ số khớp bản tính lại không dùng Spark'),
            ('T04-full', 'PaySim đầy đủ', f'Hai lần chạy {n} dòng giống hệt nhau')]
    table(s[7], 0.68, 2.05, [1.25, 2.1, 7.4, 1.2], [['Mã', 'Kiểm thử', 'Thực đo', 'Kết quả']] +
          [[*line, status[line[0]]] for line in what], row_height=0.42, size=15, left=(0, 1, 2))

    # 9. Kết quả và giới hạn
    fill(s[8], f'Toàn bộ {vn(run["fraud_count"])} vụ gian lận, {vn(money / 1e9, 2)} tỷ, nằm ở chuyển tiền và rút tiền', f"""
[Khoảng 40 giây]
Nói: Chỉ hai loại có gian lận, chiếm {vn(share, 1)}% số giao dịch. Vậy có thể bỏ qua hơn một nửa số giao dịch khi kiểm tra.
Ngày 17 thiệt hại cao nhất, {vn(float(d['top'][0]['fraud_amount']) / 1e6, 1)} triệu.

Hỏi: Kết luận này dùng cho ngân hàng thật được không?
Đáp: Chưa. PaySim là dữ liệu mô phỏng, trình mô phỏng chỉ sinh gian lận ở hai loại này. Muốn dùng phải kiểm lại trên dữ liệu thật.
Hỏi: Hệ thống có phát hiện gian lận mới không?
Đáp: Không. Hệ thống thống kê theo nhãn isFraud có sẵn, chưa có mô hình dự đoán.
""", [('Giá trị', [f'Chỉ cần kiểm {vn(share, 1)}% số giao dịch là bao hết các vụ gian lận trong PaySim.']),
      ('Giới hạn', ['Dữ liệu mô phỏng, một máy, xử lý theo lô.', 'Thống kê nhãn có sẵn, chưa dự đoán.']),
      ('Nếu ×100', ['Khoảng 50 GB: nguồn chuyển sang Parquet, chạy cluster, kiểm shuffle ở bước tìm khóa trùng trước tiên.'])],
         width=5.35, label=1.15, size=15)
    s[8].shapes.add_picture(str(FIGURES / 'cp7_gian_lan_theo_ngay.png'), Inches(6.2), Inches(2.3), width=Inches(6.5))
    box(s[8], 6.25, 5.3, 6.4, 1.3, [
        'Tiền gian lận theo ngày, tính từ bảng Gold.',
        ('Ngày 31: ', f'cả {vn(d["days"][31][0])} giao dịch đều là gian lận, dấu hiệu rõ của dữ liệu mô phỏng.')], size=14, space=3)

    # 10. Đóng góp
    fill(s[9], 'Chạy được bằng một lệnh, đúng khi đối chiếu độc lập, người khác chạy lại được', """
[Khoảng 25 giây, rồi chuyển sang demo]
Mỗi thành viên tự nói một câu về phần mình và mở được minh chứng. Chi tiết: reports/dong-gop-ca-nhan.md

Câu hỏi cá nhân thường gặp: bạn làm phần nào, chỉ một đoạn code hoặc test và giải thích, một lỗi bạn đã gặp, nếu làm lại sẽ đổi gì.
""", [None, None, None,
      ('Kết luận', ['Pipeline batch có kiểm soát lỗi, đã chạy trên hai máy với kết quả trùng nhau. Việc tiếp theo: nguồn event và cảnh báo sớm.'])],
         top=5.75, bottom=6.75, label=1.4, size=16)
    team = [['Thành viên', 'Phần phụ trách', 'Minh chứng'],
            ['Hương', 'Pipeline CP3, đo và tối ưu CP4, tổng hợp tài liệu', 'Commit 69bfe00, 1c4e2d5, cd5105e'],
            ['Hằng My', 'Schema, quy tắc chất lượng', 'Phụ trách test T02'],
            ['Dương', 'Môi trường, nạp dữ liệu, manifest; chạy lại', 'Commit 694f102, eccd48e; T04, T05'],
            ['Dũng', 'Lưu trữ, truy vấn, pipeline một lệnh, kiểm thử', 'Commit 42d9bbd, d094374; T03, T06']]
    table(s[9], 0.68, 2.15, [1.6, 5.9, 4.45], team, row_height=0.66, size=16, left=(0, 1, 2))
    prs.save(OUT)
    print('->', OUT.relative_to(ROOT).as_posix(), '|', d['run_dir'].name)
    if not all(m['mssv'] for m in d['members']):
        print('CHÚ Ý: chưa có MSSV. Điền reports/thanh_vien.json rồi chạy lại.')


if __name__ == '__main__':
    main()
