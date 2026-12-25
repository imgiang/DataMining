"""LAB 2 - E1: cùng 120 event, chia 4x30 hay 6x20 thì độ trễ khác nhau thế nào?

Điều kiện giữ bằng nhau: cùng 120 event, cùng tốc độ phát RATE event/giây, cùng maxFilesPerTrigger=1,
cùng trigger (xử lý ngay khi có dữ liệu), cùng phiên Spark, thư mục và checkpoint riêng cho mỗi lần chạy.
Một lượt khởi động (bỏ kết quả) chạy trước; thứ tự hai kịch bản đảo qua lại giữa các vòng.

Độ trễ của một file = lúc micro-batch chứa file đó kết thúc - lúc file xuất hiện trong inbox.
"""
import argparse
import json
import statistics
import time
from common import ROOT, spark_session, ensure_dirs
from stream_helpers import batch_progress, emit, load_events, reset, start_query

RATE = 20  # event/giây: file 30 event ra mỗi 1,5 s; file 20 event ra mỗi 1,0 s
SCENARIOS = {'4x30': 30, '6x20': 20}

parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
parser.add_argument('--repeats', type=int, default=3)
repeats = parser.parse_args().repeats

ensure_dirs()
events = load_events(120)
spark = spark_session('ADM-Lab2-E1')


def run(name, size, label):
    base = ROOT / 'stream' / 'e1' / f'{name}_{label}'
    inbox, checkpoint = base / 'inbox', base / 'checkpoint'
    outbox = ROOT / 'lake' / 'e1' / f'{name}_{label}'
    reset(inbox, checkpoint, outbox)
    chunks = [events[i:i+size] for i in range(0, len(events), size)]
    query = start_query(spark, inbox, outbox, checkpoint, max_files=1, trigger='0 seconds')
    emitted = {}
    try:
        start = time.time()
        for i, chunk in enumerate(chunks):
            # File chỉ đóng lại khi đã gom đủ `size` event ở tốc độ RATE.
            time.sleep(max(0.0, start + (i + 1) * size / RATE - time.time()))
            target = inbox / f'part_{i:02d}.json'
            emit(chunk, target)
            emitted[target.name] = time.time()
        query.processAllAvailable()
        progress = batch_progress(query, checkpoint)
    finally:
        query.stop()
    received = spark.read.parquet(str(outbox)).count()
    if received != len(events) or [len(r['files']) for r in progress] != [1] * len(chunks):
        raise AssertionError(f'{name}: nhận {received} event, tiến trình {progress}')
    batches = [{'batch_id': r['batch_id'], 'events': r['input_rows'], 'trigger_ms': r['trigger_ms'],
                'latency_ms': round((r['finished_epoch'] - emitted[r['files'][0]]) * 1000)} for r in progress]
    return {'batches': batches,
            'first_emit_to_done_s': round(progress[-1]['finished_epoch'] - min(emitted.values()), 3),
            'stream_start_to_done_s': round(progress[-1]['finished_epoch'] - start, 3)}


try:
    run('4x30', 30, 'warmup')
    runs = {name: [] for name in SCENARIOS}
    for i in range(repeats):
        order = list(SCENARIOS) if i % 2 == 0 else list(reversed(SCENARIOS))
        for name in order:
            runs[name].append(run(name, SCENARIOS[name], f'run{i+1}'))
    summary = {}
    for name, size in SCENARIOS.items():
        batches = [b for r in runs[name] for b in r['batches']]
        latency = [b['latency_ms'] for b in batches]
        summary[name] = {
            'files': 120 // size, 'events_per_batch': sorted({b['events'] for b in batches}),
            'emit_interval_s': size / RATE,
            'latency_ms_median': statistics.median(latency),
            'latency_ms_min': min(latency), 'latency_ms_max': max(latency),
            'trigger_ms_median': statistics.median(b['trigger_ms'] for b in batches),
            'total_processing_ms_median': statistics.median(sum(b['trigger_ms'] for b in r['batches']) for r in runs[name]),
            'stream_start_to_done_s_median': statistics.median(r['stream_start_to_done_s'] for r in runs[name]),
            # Tính theo công thức, không phải đo: event trong file chờ trung bình (n-1)/2 nhịp tới khi file đóng.
            'wait_in_file_ms_computed': round((size - 1) / 2 / RATE * 1000)}
    result = {'rate_events_per_s': RATE, 'repeats': repeats, 'max_files_per_trigger': 1,
              'trigger': 'processingTime=0 seconds', 'summary': summary, 'runs': runs}
    (ROOT / 'reports' / 'lab2_e1.json').write_text(json.dumps(result, indent=2, ensure_ascii=False), encoding='utf-8')
    print(json.dumps(summary, indent=2, ensure_ascii=False))
    for name in SCENARIOS:
        for i, r in enumerate(runs[name], 1):
            print(name, f'lần {i}', 'độ trễ từng batch (ms):', [b['latency_ms'] for b in r['batches']])
finally:
    spark.stop()
