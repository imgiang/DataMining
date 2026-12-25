"""Hàm dùng chung cho các bài streaming của Lab 2 (lab2_stream, lab2_restart, lab2_e1_microbatch)."""
import csv
import json
import shutil
from datetime import datetime
from pathlib import Path
from urllib.parse import unquote, urlparse
from pyspark.sql import functions as F
from common import ROOT

EVENT_SCHEMA = ('event_id BIGINT, event_time STRING, hr INT, temp DOUBLE, '
                'hum DOUBLE, cnt INT, source STRING')


def load_events(limit=120):
    """Lấy `limit` dòng đầu của hour.csv làm sự kiện phát lại."""
    source = ROOT / 'data' / 'raw' / 'hour.csv'
    if not source.exists():
        raise SystemExit('Chạy scripts/generate_data.py trước')
    events = []
    with source.open(newline='', encoding='utf-8') as fp:
        for row in csv.DictReader(fp):
            events.append({'event_id': int(row['instant']),
                           'event_time': f"{row['dteday']} {int(row['hr']):02d}:00:00",
                           'hr': int(row['hr']), 'temp': float(row['temp']),
                           'hum': float(row['hum']), 'cnt': int(row['cnt']),
                           'source': 'local_file_replay'})
            if len(events) == limit:
                break
    return events


def reset(*paths):
    """Demo tái lập: xóa trạng thái CŨ của chính thí nghiệm này rồi tạo lại thư mục rỗng."""
    for path in paths:
        if path.exists():
            shutil.rmtree(path)
        path.mkdir(parents=True)


def emit(events, target: Path):
    """Ghi xong file tạm rồi mới đổi tên vào inbox, để Spark không đọc file dở dang."""
    pending = target.parent.parent / f'pending_{target.stem}.tmp'
    pending.write_text(''.join(json.dumps(e, ensure_ascii=False) + '\n' for e in events), encoding='utf-8')
    pending.replace(target)


def start_query(spark, inbox, outbox, checkpoint, max_files=1, trigger='2 seconds'):
    stream = (spark.readStream.schema(EVENT_SCHEMA).option('maxFilesPerTrigger', max_files)
              .json(str(inbox))
              .withColumn('event_ts', F.to_timestamp('event_time', 'yyyy-MM-dd HH:mm:ss')))
    return (stream.writeStream.format('parquet')
            .option('path', str(outbox))
            .option('checkpointLocation', str(checkpoint))
            .trigger(processingTime=trigger).start())


def files_per_batch(checkpoint: Path):
    """Đọc nhật ký nguồn trong checkpoint: batch nào đã nhận file nào."""
    mapping = {}
    for log in (checkpoint / 'sources' / '0').iterdir():
        if log.name.startswith('.'):
            continue
        for line in log.read_text(encoding='utf-8').splitlines()[1:]:  # dòng đầu là phiên bản "v1"
            entry = json.loads(line)
            mapping.setdefault(entry['batchId'], set()).add(Path(unquote(urlparse(entry['path']).path)).name)
    return {batch: sorted(names) for batch, names in sorted(mapping.items())}


def batch_progress(query, checkpoint: Path):
    """Một dòng cho mỗi micro-batch có dữ liệu, lấy từ query.recentProgress."""
    files = files_per_batch(checkpoint)
    rows = []
    for p in query.recentProgress:
        if p['numInputRows'] == 0:
            continue
        started = datetime.fromisoformat(p['timestamp'].replace('Z', '+00:00')).timestamp()
        took = p['durationMs']['triggerExecution']
        rows.append({'batch_id': p['batchId'], 'trigger_start': p['timestamp'],
                     'files': files.get(p['batchId'], []), 'input_rows': p['numInputRows'],
                     'trigger_ms': took, 'finished_epoch': started + took / 1000})
    return rows


def print_progress(rows):
    print(f"{'batch':>5}  {'bắt đầu trigger (UTC)':<25} {'số file':>7} {'event':>6} {'xử lý (ms)':>11}  file")
    for r in rows:
        print(f"{r['batch_id']:>5}  {r['trigger_start']:<25} {len(r['files']):>7} {r['input_rows']:>6} "
              f"{r['trigger_ms']:>11}  {', '.join(r['files'])}")
