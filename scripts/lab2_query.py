"""LAB 2: câu truy vấn kiểm tra dữ liệu Bronze, DataFrame API và Spark SQL.

Mục 5.2 của đề: nhóm theo hr và weathersit, tìm nhóm có AVG(cnt) lớn nhất, và đo số file thực đọc
để chứng minh partition pruning.
"""
import json
from pyspark.sql import functions as F
from common import ROOT, spark_session

SQL_MONTH = ('SELECT yr, mnth, COUNT(*) AS n, ROUND(AVG(cnt),2) AS avg_cnt '
             'FROM bike_bronze GROUP BY yr,mnth ORDER BY yr,mnth')
SQL_HR = ('SELECT hr, COUNT(*) AS n, ROUND(AVG(cnt),2) AS avg_cnt '
          'FROM bike_bronze GROUP BY hr ORDER BY avg_cnt DESC, hr')
SQL_WEATHER = ('SELECT weathersit, COUNT(*) AS n, ROUND(AVG(cnt),2) AS avg_cnt '
               'FROM bike_bronze GROUP BY weathersit ORDER BY avg_cnt DESC, weathersit')
SQL_HR_DAYTYPE = ('SELECT hr, workingday, ROUND(AVG(cnt),2) AS avg_cnt '
                  'FROM bike_bronze GROUP BY hr, workingday ORDER BY avg_cnt DESC, hr LIMIT 5')


def scan_metrics(df):
    """Chạy df rồi đọc chỉ số của nút FileScan: Spark thực sự mở bao nhiêu file."""
    rows = len(df.collect())
    leaves = df._jdf.queryExecution().executedPlan().collectLeaves()
    metrics = leaves.apply(0).metrics()
    return {'rows': rows, 'files_read': metrics.apply('numFiles').value(),
            'bytes_read': metrics.apply('filesSize').value()}


spark = spark_session('ADM-Lab2-SQL')
try:
    df = spark.read.parquet(str(ROOT/'lake'/'bronze'))
    df.createOrReplaceTempView('bike_bronze')
    result = {}
    for key, title, sql in [
            ('by_month', 'Spark SQL: số lượt thuê trung bình theo năm và tháng', SQL_MONTH),
            ('by_hr', 'Mục 5.2: AVG(cnt) theo giờ, giảm dần', SQL_HR),
            ('by_weathersit', 'Mục 5.2: AVG(cnt) theo mức thời tiết, giảm dần', SQL_WEATHER),
            ('top_hr_workingday', 'Mục 5.2: 5 nhóm giờ x loại ngày cao nhất', SQL_HR_DAYTYPE)]:
        print(f'\n{title}\n{sql}')
        table = spark.sql(sql)
        table.show(24, truncate=False)
        result[key] = {'sql': sql, 'rows': [r.asDict() for r in table.collect()]}

    print('Ví dụ lọc có thể tận dụng partition pruning')
    pruned = df.filter((F.col('yr')==0) & (F.col('mnth')==1))
    pruned.explain('formatted')
    # Cùng lấy tháng 1/2011 nhưng lọc theo dteday (không phải cột phân vùng) để đối chứng.
    by_date = df.filter(F.col('dteday').between('2011-01-01', '2011-01-31'))
    result['partition_pruning'] = {'filter_yr_mnth': scan_metrics(pruned),
                                   'filter_dteday': scan_metrics(by_date)}
    print(json.dumps(result['partition_pruning'], indent=2))
    a, b = result['partition_pruning'].values()
    assert a['rows'] == b['rows'] == 744 and a['files_read'] < b['files_read']
    (ROOT/'reports'/'lab2_query.json').write_text(
        json.dumps(result, indent=2, ensure_ascii=False), encoding='utf-8')
finally:
    spark.stop()
