"""LAB 2: mô phỏng luồng file JSON vào Spark Structured Streaming local.

Mặc định chạy đúng bản mẫu: 4 file x 30 event, maxFilesPerTrigger=1. Mục 5.1 của đề:
  --max-files 2             đổi maxFilesPerTrigger, giữ nguyên nhịp phát 2,5 giây/file
  --max-files 2 --backlog   phát sẵn cả 4 file rồi mới khởi động luồng (có tồn đọng)
"""
import argparse
import json
import time
from common import ROOT, spark_session, ensure_dirs
from stream_helpers import batch_progress, emit, load_events, print_progress, reset, start_query

parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
parser.add_argument('--max-files', type=int, default=1, help='maxFilesPerTrigger (mặc định 1)')
parser.add_argument('--backlog', action='store_true', help='phát hết file trước khi khởi động luồng')
args = parser.parse_args()
# Bản mẫu giữ đường dẫn gốc; mỗi biến thể có inbox/checkpoint/output riêng.
variant = '' if args.max_files == 1 and not args.backlog else f"_max{args.max_files}{'_backlog' if args.backlog else ''}"

ensure_dirs()
base = ROOT / 'stream' / variant.lstrip('_') if variant else ROOT / 'stream'
inbox, checkpoint = base / 'inbox', base / 'checkpoint'
outbox = ROOT / 'lake' / f'stream_bronze{variant}'
reset(inbox, checkpoint, outbox)  # demo tái lập: XÓA trạng thái streaming CŨ

events = load_events(120)
chunks = [events[i:i+30] for i in range(0, len(events), 30)]


def produce(pause):
    for i, chunk in enumerate(chunks):
        emit(chunk, inbox / f'batch_{i:02d}.json')
        print(f'Đã phát batch {i+1}/{len(chunks)}: batch_{i:02d}.json')
        time.sleep(pause)


spark = spark_session('ADM-Lab2-Stream')
query = None
try:
    if args.backlog:
        produce(pause=0)
    query = start_query(spark, inbox, outbox, checkpoint, max_files=args.max_files)
    if not args.backlog:
        produce(pause=2.5)
    query.processAllAvailable()
    rows = spark.read.parquet(str(outbox)).count()
    progress = batch_progress(query, checkpoint)
    print_progress(progress)
    res = {'emitted_files':len(chunks),'expected_events':len(events),'received_events':rows,
           'engine':'Spark Structured Streaming file source',
           'max_files_per_trigger': args.max_files, 'backlog': args.backlog,
           'events_per_file': [len(c) for c in chunks], 'micro_batches': progress}
    (ROOT / 'reports' / f'lab2_stream{variant}.json').write_text(json.dumps(res,indent=2,ensure_ascii=False),encoding='utf-8')
    print(json.dumps({k: v for k, v in res.items() if k != 'micro_batches'},ensure_ascii=False))
    if rows != len(events):
        raise AssertionError(f'Dự kiến {len(events)} bản ghi, nhận {rows}')
finally:
    if query is not None and query.isActive:
        query.stop()
    spark.stop()
