"""Hình cho slide và báo cáo Checkpoint 7 (matplotlib). Số liệu lấy từ evidence qua checkpoint7_data.py.

    python reports/build_checkpoint7_figures.py    -> reports/figures/cp7_*.png
"""
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import FancyArrowPatch, Rectangle  # noqa: E402

from checkpoint7_data import ROOT, collect, vn  # noqa: E402

OUT = ROOT / 'reports' / 'figures'
BLUE, MUTED, ORANGE, INK, INK2, GRID = '#2a78d6', '#a9c6ea', '#eb6834', '#0b0b0b', '#52514e', '#e4e3df'
plt.rcParams.update({'font.family': 'Segoe UI', 'text.color': INK, 'axes.labelcolor': INK2,
                     'xtick.color': INK2, 'ytick.color': INK2})


def bare(ax, axis):
    ax.spines[['top', 'right', 'left']].set_visible(False)
    ax.spines['bottom'].set_color(INK2)
    ax.grid(axis=axis, color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    ax.tick_params(length=0)


def fraud_by_day(d):
    top = {r['day_index'] for r in d['top']}
    fig, ax = plt.subplots(figsize=(8.4, 3.7), dpi=200)
    for day, (_, _, amount) in sorted(d['days'].items()):
        value = float(amount) / 1e6
        ax.bar(day, value, width=0.78, color=BLUE if day in top else MUTED)
        if day in top:
            ax.text(day, value + 8, vn(value), ha='center', fontsize=9, fontweight='bold')
    ax.set_xticks([1, 5, 10, 15, 17, 20, 25, 31])
    ax.set_xlim(0.3, 31.7)
    ax.set_xlabel('Ngày mô phỏng (xanh đậm: 5 ngày cao nhất)')
    ax.set_ylabel('Tiền gian lận (triệu)')
    bare(ax, 'y')
    fig.tight_layout()
    fig.savefig(OUT / 'cp7_gian_lan_theo_ngay.png')
    plt.close(fig)


def benchmark(d):
    total = d['bench']['elapsed_seconds']
    pairs = list(zip(total['baseline']['runs'], total['optimized']['runs']))
    fig, ax = plt.subplots(figsize=(7.2, 2.9), dpi=200)
    for i, (b, o) in enumerate(pairs, 1):
        ax.plot([o, b], [i, i], color='#c9c7c0', linewidth=2, zorder=1)
        ax.scatter(b, i, s=60, color=ORANGE, zorder=2, label='Baseline (phân loại CSV 2 lần)' if i == 1 else None)
        ax.scatter(o, i, s=60, color=BLUE, zorder=2, label='Tối ưu (phân loại 1 lần)' if i == 1 else None)
    ax.set_yticks(range(1, len(pairs) + 1), [f'Vòng {i}' for i in range(1, len(pairs) + 1)])
    ax.invert_yaxis()
    ax.set_xlabel('Thời gian cả pipeline (giây); trục không bắt đầu từ 0')
    ax.legend(frameon=False, ncol=2, loc='lower center', bbox_to_anchor=(0.45, 1.0), fontsize=9)
    bare(ax, 'x')
    fig.tight_layout()
    fig.savefig(OUT / 'cp7_benchmark_pipeline.png')
    plt.close(fig)


def architecture(d):
    fig, ax = plt.subplots(figsize=(8.6, 3.5), dpi=200)
    ax.set_xlim(0, 100)
    ax.set_ylim(0, 42)
    ax.axis('off')

    def node(x, y, w, h, head, text, color='#0B7F8C'):
        ax.add_patch(Rectangle((x, y), w, h, facecolor='white', edgecolor=color, linewidth=1.3))
        ax.text(x + w / 2, y + h - 2.6, head, ha='center', va='center', fontsize=9, fontweight='bold', color=color)
        ax.text(x + w / 2, y + (h - 4) / 2, text, ha='center', va='center', fontsize=7.4, linespacing=1.35)

    def arrow(a, b):
        ax.add_patch(FancyArrowPatch(a, b, arrowstyle='-|>', mutation_scale=10, color=INK2, linewidth=1.1))
    names = [('Nguồn', 'PaySim CSV\n493,5 MB'), ('Bronze', 'bản gốc, manifest\nkiểm SHA-256'),
             ('Silver', '7 quy tắc chất lượng\nParquet theo ngày'), ('Gold', f'{d["run"]["gold_rows"]} dòng KPI\nngày × loại'),
             ('Serving', 'Spark SQL\nserve.py')]
    for i, (head, text) in enumerate(names):
        node(1 + i * 20.2, 26, 16.5, 13, head, text, '#A56B46' if i == 0 else '#0B7F8C')
        if i < 4:
            arrow((17.7 + i * 20.2, 32.5), (21 + i * 20.2, 32.5))
    node(41.4, 6, 16.5, 11, 'Rejects', 'dòng lỗi kèm lý do', '#A56B46')
    arrow((49.6, 26), (49.6, 17.2))
    node(61.6, 6, 16.5, 11, 'Quality gate', f'{d["quality"]["checks_total"]} kiểm tra')
    arrow((69.8, 26), (69.8, 17.2))
    node(81.8, 6, 16.5, 11, 'latest.json', 'chỉ đổi khi\nmọi kiểm tra đạt')
    arrow((78.3, 11.5), (81.6, 11.5))
    arrow((90, 17.2), (90, 25.8))
    ax.text(1, 11.5, 'Mỗi lần chạy, kể cả lỗi, ghi một dòng\nvào logs/pipeline_runs.jsonl', fontsize=7.8,
            va='center', color=INK2, linespacing=1.4)
    fig.tight_layout(pad=0.3)
    fig.savefig(OUT / 'cp7_kien_truc.png')
    plt.close(fig)


if __name__ == '__main__':
    data = collect()
    fraud_by_day(data)
    benchmark(data)
    architecture(data)
    print('-> reports/figures/cp7_*.png')
