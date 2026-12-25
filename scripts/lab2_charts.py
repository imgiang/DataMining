"""LAB 2: vẽ biểu đồ báo cáo từ các JSON trong reports/ (không tính lại số liệu)."""
import json
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.patches import Patch
from common import ROOT

OUT = ROOT / 'reports' / 'lab2' / 'figures'
BLUE, ORANGE = '#257de0', '#f47230'
INK, MUTED, GRID = '#191919', '#666666', '#e6e6e6'
plt.rcParams.update({'font.family': 'Segoe UI', 'font.size': 10, 'text.color': INK, 'axes.labelcolor': MUTED,
                     'xtick.color': MUTED, 'ytick.color': MUTED, 'axes.edgecolor': GRID, 'axes.axisbelow': True})


def load(name):
    return json.loads((ROOT / 'reports' / f'{name}.json').read_text(encoding='utf-8'))


def vn(value, digits=0):
    """1234.5 -> '1.234,5' theo cách viết số tiếng Việt."""
    return f'{value:,.{digits}f}'.replace(',', '_').replace('.', ',').replace('_', '.')


def clean(ax, grid):
    ax.spines[['top', 'right', 'left' if grid == 'y' else 'bottom']].set_visible(False)
    ax.grid(axis=grid, color=GRID, linewidth=0.8)
    ax.tick_params(length=0)


def save(fig, name):
    OUT.mkdir(parents=True, exist_ok=True)
    fig.savefig(OUT / name, dpi=200, facecolor='white', bbox_inches='tight', pad_inches=0.12)
    plt.close(fig)
    print('Đã vẽ', (OUT / name).relative_to(ROOT))


def chart_hr():
    rows = sorted(load('lab2_query')['by_hr']['rows'], key=lambda r: r['hr'])
    hours, values = [r['hr'] for r in rows], [r['avg_cnt'] for r in rows]
    fig, ax = plt.subplots(figsize=(7.6, 3.1))
    ax.bar(hours, values, width=0.66, color=BLUE)
    ranked = sorted(zip(values, hours), reverse=True)
    for value, hour in (ranked[0], ranked[-1]):  # chỉ ghi số ở giờ cao nhất và thấp nhất
        ax.text(hour, value + 5, vn(value, 1), ha='center', va='bottom', fontsize=8.5)
    ax.set_xticks(hours)
    ax.set_ylim(0, 290)
    ax.set_xlabel('Giờ trong ngày (hr)')
    ax.set_ylabel('AVG(cnt), lượt thuê/giờ')
    clean(ax, 'y')
    save(fig, 'hinh3_avg_cnt_theo_gio.png')


def chart_e1():
    s = load('lab2_e1')['summary']
    names = ['4x30', '6x20']
    labels = ['4 file × 30 event', '6 file × 20 event']
    wait = [s[n]['wait_in_file_ms_computed'] for n in names]
    latency = [s[n]['latency_ms_median'] for n in names]
    total = [s[n]['total_processing_ms_median'] for n in names]
    fig, (left, right) = plt.subplots(1, 2, figsize=(7.6, 2.2), gridspec_kw={'wspace': 0.12, 'width_ratios': [1.25, 1]})
    y = [1, 0]
    left.barh(y, wait, height=0.42, color=BLUE, edgecolor='white', linewidth=1.5)
    left.barh(y, latency, left=wait, height=0.42, color=ORANGE, edgecolor='white', linewidth=1.5)
    for yi, w, l in zip(y, wait, latency):
        left.text(w / 2, yi, vn(w), ha='center', va='center', color='white', fontsize=9)
        left.text(w + l + 14, yi, vn(w + l), va='center', fontsize=9)
    left.set_yticks(y, labels, color=INK)
    left.set_xlim(0, 1050)
    left.set_title('Độ trễ trung bình của một event (ms)', loc='left', fontsize=10, pad=8)
    left.legend(handles=[Patch(color=BLUE, label='Chờ gom vào file (tính)'), Patch(color=ORANGE, label='Spark xử lý xong (đo)')],
                loc='upper left', bbox_to_anchor=(0, -0.14), ncols=2, frameon=False, fontsize=8.5, handlelength=1, columnspacing=1.2)
    right.barh(y, total, height=0.42, color=ORANGE)
    for yi, t in zip(y, total):
        right.text(t + 14, yi, vn(t), va='center', fontsize=9)
    right.set_yticks(y, ['', ''])
    right.set_xlim(0, 1050)
    right.set_title('Tổng thời gian Spark bận cho 120 event (ms)', loc='left', fontsize=10, pad=8)
    for ax in (left, right):
        ax.set_xticks([0, 250, 500, 750, 1000])
        clean(ax, 'x')
    save(fig, 'hinh9_e1_bieu_do.png')


def chart_e2():
    scales = load('lab2_e2')['scales']
    names = list(scales)
    size = [scales[n]['parquet_bytes'] / 1e6 for n in names]
    x = range(len(names))
    fig, (left, right) = plt.subplots(1, 2, figsize=(7.6, 2.6), gridspec_kw={'wspace': 0.22})
    left.bar(x, size, width=0.34, color=BLUE)
    for xi, v in zip(x, size):
        left.text(xi, v + 0.12, vn(v, 2), ha='center', fontsize=9)
    left.set_ylim(0, 6.2)
    left.set_title('Dung lượng Parquet (MB)', loc='left', fontsize=10, pad=8)
    for xi, n in zip(x, names):
        runs, median = scales[n]['query_ms_runs'], scales[n]['query_ms_median']
        right.scatter([xi] * len(runs), runs, s=42, color=BLUE, edgecolor='white', linewidth=1.2, zorder=3)
        right.plot([xi - 0.16, xi + 0.16], [median] * 2, color=ORANGE, linewidth=2.2, zorder=2)
        right.text(xi + 0.2, median, vn(median), va='center', fontsize=9)
    right.set_ylim(0, max(max(scales[n]['query_ms_runs']) for n in names) * 1.2)
    right.set_title('Thời gian truy vấn (ms): 3 lần đo và trung vị', loc='left', fontsize=10, pad=8)
    for ax in (left, right):
        ax.set_xticks(list(x), [n.replace('x', '×') for n in names])
        ax.set_xlim(-0.5, len(names) - 0.4)
        clean(ax, 'y')
    save(fig, 'hinh10_e2_bieu_do.png')


chart_hr()
chart_e1()
chart_e2()
