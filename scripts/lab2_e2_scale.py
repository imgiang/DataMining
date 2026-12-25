"""LAB 2 - E2: dung lượng Parquet và thời gian truy vấn khi nhân dữ liệu 1x, 5x, 10x.

Cùng truy vấn tổng hợp, cùng số file (4), cùng phiên Spark. Mỗi mức chạy một lượt khởi động (bỏ),
rồi đo `--repeats` lần theo vòng xen kẽ và lấy trung vị. Dữ liệu là BẢN SAO: không phải mẫu độc lập,
và local[2] không phải cluster.
"""
import argparse
import json
import statistics
import time
from pyspark.sql import functions as F
from common import ROOT, spark_session, ensure_dirs

SCALES = (1, 5, 10)
SQL = ('SELECT hr, COUNT(*) AS n, AVG(cnt) AS avg_cnt, STDDEV(cnt) AS sd_cnt, AVG(temp) AS avg_temp '
       'FROM {view} GROUP BY hr ORDER BY hr')

parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
parser.add_argument('--repeats', type=int, default=3)
repeats = parser.parse_args().repeats

ensure_dirs()
bronze = ROOT / 'lake' / 'bronze'
if not bronze.exists():
    raise SystemExit('Chạy scripts/lab2_batch.py trước')
spark = spark_session('ADM-Lab2-E2')


def timed_query(scale):
    start = time.perf_counter()
    rows = spark.sql(SQL.format(view=f'x{scale}')).collect()
    return (time.perf_counter() - start) * 1000, rows


try:
    source = spark.read.parquet(str(bronze)).cache()
    source_rows = source.count()
    table = {}
    for scale in SCALES:
        folder = ROOT / 'lake' / 'e2' / f'x{scale}'
        (source.crossJoin(spark.range(0, scale).toDF('replica'))
         .withColumn('synthetic_id', F.concat_ws('-', 'instant', 'replica'))
         .repartition(4).write.mode('overwrite').parquet(str(folder)))
        files = [p.stat().st_size for p in folder.glob('*.parquet')]
        spark.read.parquet(str(folder)).createOrReplaceTempView(f'x{scale}')
        table[scale] = {'rows': spark.table(f'x{scale}').count(), 'files': len(files), 'parquet_bytes': sum(files)}
    source.unpersist()
    for _ in range(2):  # khởi động: nạp lớp Java, sinh mã, cache file của hệ điều hành
        for scale in SCALES:
            timed_query(scale)
    times, answers = {s: [] for s in SCALES}, {}
    for i in range(repeats):
        for scale in (SCALES if i % 2 == 0 else reversed(SCALES)):
            ms, answers[scale] = timed_query(scale)
            times[scale].append(round(ms, 1))
    for scale in SCALES:
        peak = max(answers[scale], key=lambda r: r['avg_cnt'])
        table[scale].update({
            'rows_ok': table[scale]['rows'] == scale * source_rows,
            'query_ms_runs': times[scale], 'query_ms_median': statistics.median(times[scale]),
            'peak_hr': peak['hr'], 'peak_avg_cnt': round(peak['avg_cnt'], 4),
            # Sai số chuẩn "ảo": bản sao làm n tăng nên con số nhỏ đi dù không có thông tin mới.
            'peak_naive_standard_error': round(peak['sd_cnt'] / peak['n'] ** 0.5, 4)})
        assert table[scale]['rows_ok'] and table[scale]['peak_avg_cnt'] == table[1]['peak_avg_cnt']
    result = {'sql': SQL.format(view='x<scale>'), 'repeats': repeats, 'master': spark.sparkContext.master,
              'scales': {f'{s}x': table[s] for s in SCALES}}
    (ROOT / 'reports' / 'lab2_e2.json').write_text(json.dumps(result, indent=2, ensure_ascii=False), encoding='utf-8')
    print(json.dumps(result, indent=2, ensure_ascii=False))
finally:
    spark.stop()
