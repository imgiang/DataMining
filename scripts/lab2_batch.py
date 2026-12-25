"""LAB 2: đọc CSV, kiểm tra chất lượng, ghi Bronze Parquet phân vùng; mở rộng giả lập.

Mặc định chạy đúng bản mẫu (scale_demo 10x). Mục 5.3 của đề: --copies 15 ghi ra thư mục riêng
lake/scale_demo_15x; đối chiếu schema suy ra với schema cố định; đo dung lượng thư mục.
"""
import argparse
import json
from pyspark.sql import functions as F
from common import ROOT, spark_session, ensure_dirs

# Schema cố định của hour.csv (17 cột). Dùng để phát hiện file nguồn đổi kiểu hoặc đổi cột.
FIXED_SCHEMA = [
    ('instant','int'), ('dteday','date'), ('season','int'), ('yr','int'), ('mnth','int'), ('hr','int'),
    ('holiday','int'), ('weekday','int'), ('workingday','int'), ('weathersit','int'),
    ('temp','double'), ('atemp','double'), ('hum','double'), ('windspeed','double'),
    ('casual','int'), ('registered','int'), ('cnt','int')]


def parquet_size(folder):
    """(số file .parquet, tổng byte) — không tính _SUCCESS và file .crc."""
    sizes = [p.stat().st_size for p in folder.rglob('*.parquet')]
    return len(sizes), sum(sizes)


parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('--copies', type=int, default=10, help='số bản sao trong scale_demo (mặc định 10)')
copies = parser.parse_args().copies
if copies < 1:
    parser.error('--copies phải >= 1')
suffix = '' if copies == 10 else f'_{copies}x'

ensure_dirs()
source = ROOT / 'data' / 'raw' / 'hour.csv'
if not source.exists():
    raise SystemExit('Chưa có data/raw/hour.csv. Chạy: python scripts/generate_data.py')
spark = spark_session('ADM-Lab2-Batch')
try:
    df = (spark.read.option('header', True).option('inferSchema', True)
          .csv(str(source)))
    expected = {'instant','dteday','yr','mnth','hr','temp','hum','cnt'}
    if not expected.issubset(df.columns):
        raise ValueError('Thiếu cột bắt buộc: ' + str(expected - set(df.columns)))
    df.printSchema()
    schema_ok = df.dtypes == FIXED_SCHEMA
    if not schema_ok:
        raise ValueError(f'Schema suy ra khác schema cố định: {df.dtypes}')
    df = df.withColumn('event_ts', F.to_timestamp(
        F.concat(F.col('dteday').cast('string'), F.lit(' '), F.lpad(F.col('hr').cast('string'),2,'0'), F.lit(':00:00')),
        'yyyy-MM-dd HH:mm:ss'))
    rows = df.count()
    null_ts = df.filter(F.col('event_ts').isNull()).count()
    if null_ts:
        raise ValueError(f'{null_ts} thời điểm event_ts không hợp lệ')
    bronze = ROOT / 'lake' / 'bronze'
    (df.repartition(2).write.mode('overwrite').partitionBy('yr','mnth').parquet(str(bronze)))
    bronze_df = spark.read.parquet(str(bronze))
    confirm = bronze_df.count()
    # Số dòng bằng nhau chưa đủ: so cả nội dung theo hai chiều (partitionBy đẩy yr, mnth ra cuối).
    same_order = bronze_df.select(df.columns)
    content_diff = df.exceptAll(same_order).count() + same_order.exceptAll(df).count()
    # Dữ liệu dưới đây chỉ NHÂN BẢN nhằm thử tốc độ xử lý; KHÔNG phải dữ liệu thực mới.
    scaled = (df.crossJoin(spark.range(0,copies).toDF('replica'))
              .withColumn('synthetic_id', F.concat_ws('-', F.col('instant'), F.col('replica'))))
    scaled_rows = scaled.count()
    scale_dir = ROOT / 'lake' / f'scale_demo{suffix}'
    (scaled.repartition(4).write.mode('overwrite').parquet(str(scale_dir)))
    bronze_files, bronze_bytes = parquet_size(bronze)
    scale_files, scale_bytes = parquet_size(scale_dir)
    checks = {'source_rows == bronze_rows': rows == confirm,
              f'scale_demo_rows == {copies} x source_rows': scaled_rows == copies * rows,
              'schema suy ra == schema cố định': schema_ok,
              'nội dung Bronze == CSV (exceptAll hai chiều)': content_diff == 0}
    output = {'source_rows': rows, 'bronze_rows': confirm, 'scale_demo_rows': scaled_rows,
              'scale_copies': copies, 'checks': checks,
              'csv_bytes': source.stat().st_size,
              'bronze_files': bronze_files, 'bronze_bytes': bronze_bytes,
              'scale_demo_files': scale_files, 'scale_demo_bytes': scale_bytes,
              'source_columns': df.columns, 'bronze_partitions': ['yr','mnth'],
              'notice': f'scale_demo chỉ là bản nhân bản {copies}x để luyện Spark'}
    (ROOT / 'reports' / f'lab2_batch{suffix}.json').write_text(json.dumps(output,indent=2,ensure_ascii=False),encoding='utf-8')
    print(json.dumps({k: v for k, v in output.items() if k != 'source_columns'},indent=2,ensure_ascii=False))
    if not all(checks.values()):
        raise AssertionError(f'Đối soát không đạt: {checks}')
finally:
    spark.stop()
