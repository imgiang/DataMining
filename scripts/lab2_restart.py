"""LAB 2, mục 5.4: checkpoint giúp gì khi luồng bị dừng rồi chạy lại?

Lần 1  phát 2 file, xử lý xong thì dừng luồng.
Lần 2  phát thêm 2 file, chạy lại với CÙNG checkpoint -> chỉ được đọc 2 file mới.
Đối chứng: chạy lại với checkpoint MỚI -> phải đọc lại cả 4 file.
"""
import json
from common import ROOT, spark_session, ensure_dirs
from stream_helpers import batch_progress, emit, load_events, print_progress, reset, start_query

ensure_dirs()
base = ROOT / 'stream' / 'restart'
inbox = base / 'inbox'
outbox = ROOT / 'lake' / 'stream_restart'
reset(inbox, base / 'checkpoint', base / 'checkpoint_new', outbox, ROOT / 'lake' / 'stream_restart_new')
events = load_events(120)

spark = spark_session('ADM-Lab2-Restart')


def run(label, checkpoint, target):
    """Chạy luồng tới khi hết dữ liệu rồi dừng hẳn, như khi tiến trình bị tắt."""
    query = start_query(spark, inbox, target, checkpoint, trigger='0 seconds')
    try:
        query.processAllAvailable()
        progress = batch_progress(query, checkpoint)
    finally:
        query.stop()
    out = spark.read.parquet(str(target))
    summary = {'events_read_this_run': sum(r['input_rows'] for r in progress),
               'batch_ids': [r['batch_id'] for r in progress],
               'rows_in_output': out.count(),
               'distinct_event_id': out.select('event_id').distinct().count()}
    print(f'\n== {label}')
    print_progress(progress)
    print(json.dumps(summary))
    return summary


try:
    for i in (0, 1):
        emit(events[i*30:(i+1)*30], inbox / f'batch_{i:02d}.json')
    result = {'run_1': run('Lần 1: 2 file đầu', base / 'checkpoint', outbox)}
    for i in (2, 3):
        emit(events[i*30:(i+1)*30], inbox / f'batch_{i:02d}.json')
    result['run_2_same_checkpoint'] = run('Lần 2: chạy lại, CÙNG checkpoint', base / 'checkpoint', outbox)
    result['control_new_checkpoint'] = run('Đối chứng: checkpoint MỚI, output mới',
                                           base / 'checkpoint_new', ROOT / 'lake' / 'stream_restart_new')
    (ROOT / 'reports' / 'lab2_restart.json').write_text(json.dumps(result, indent=2, ensure_ascii=False), encoding='utf-8')
    same, new = result['run_2_same_checkpoint'], result['control_new_checkpoint']
    assert same['events_read_this_run'] == 60 and same['rows_in_output'] == same['distinct_event_id'] == 120
    assert new['events_read_this_run'] == 120
finally:
    spark.stop()
