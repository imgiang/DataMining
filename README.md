# ADM 2026 | Four progressive local Spark labs

4 bài thực hành để học viên cao học PTIT chạy offline (sau khi cài phần mềm).

## Môi trường chuẩn
- Windows 10/11 x64 (PowerShell) hoặc Ubuntu 22.04/24.04.
- Python 3.11 x64, OpenJDK/Temurin 17, RAM >= 8 GB (khuyến nghị 16 GB), trống >= 6 GB.
- PySpark 3.5.10, chế độ `local[2]`; không yêu cầu Docker, Kafka, Hadoop cluster, cloud, GPU.
- Lưu thư mục ở đường dẫn đơn giản, không dấu, ví dụ `C:\ADM_Labs`.

## Windows PowerShell (chạy tại thư mục có README)
```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install --upgrade pip
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
java -version
.\.venv\Scripts\python.exe scripts\lab1_smoke.py
.\.venv\Scripts\python.exe scripts\generate_data.py
.\.venv\Scripts\python.exe scripts\lab2_batch.py
.\.venv\Scripts\python.exe scripts\lab2_query.py
.\.venv\Scripts\python.exe scripts\lab2_stream.py
.\.venv\Scripts\python.exe scripts\lab3_clean.py
.\.venv\Scripts\python.exe scripts\lab3_validate.py
.\.venv\Scripts\python.exe scripts\lab4_models.py
.\.venv\Scripts\python.exe scripts\lab4_nn.py
.\.venv\Scripts\python.exe scripts\lab4_temporal.py
```

## Ubuntu
```bash
python3.11 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python scripts/lab1_smoke.py
.venv/bin/python scripts/generate_data.py
.venv/bin/python scripts/lab2_batch.py
.venv/bin/python scripts/lab2_query.py
.venv/bin/python scripts/lab2_stream.py
.venv/bin/python scripts/lab3_clean.py
.venv/bin/python scripts/lab3_validate.py
.venv/bin/python scripts/lab4_models.py
.venv/bin/python scripts/lab4_nn.py
.venv/bin/python scripts/lab4_temporal.py
```

Đối với Windows, cần cấu hình `JAVA_HOME` là thư mục JDK 17 (không phải `bin`). Khuyến nghị `java -version` và biến `JAVA_HOME` đều trỏ JDK 17; khởi động lại PowerShell sau khi thay đổi biến hệ thống. KHÔNG lấy winutils.exe từ nguồn không rõ xuất xứ: khi máy chưa có winutils, `scripts/common.py` tự biên dịch `scripts/java/adm/NoWinutilsFileSystem.java` bằng JDK 17 (một lần, ra `build/nowinutils.jar`) để Spark ghi được Parquet và checkpoint. Trên Linux/WSL2 phần này không chạy. Trên Windows, chạy lần lượt từng script: hai script Spark khởi động cùng một giây có thể treo vì trùng tên file tạm.

## Lab 02 — Batch, Spark SQL và streaming
Báo cáo, ảnh, log và JSON nằm trong [reports/lab2](reports/lab2/README.md).

```powershell
.\.venv\Scripts\python.exe scripts\lab2_batch.py                             # CSV -> Bronze, scale_demo 10x
.\.venv\Scripts\python.exe scripts\lab2_query.py                             # AVG(cnt) theo tháng, hr, weathersit; partition pruning
.\.venv\Scripts\python.exe scripts\lab2_stream.py                            # 4 file x 30 event, maxFilesPerTrigger=1
.\.venv\Scripts\python.exe scripts\lab2_batch.py --copies 15                 # mục 5.3
.\.venv\Scripts\python.exe scripts\lab2_stream.py --max-files 2              # mục 5.1, giữ nhịp phát
.\.venv\Scripts\python.exe scripts\lab2_stream.py --max-files 2 --backlog    # mục 5.1, có file tồn đọng
.\.venv\Scripts\python.exe scripts\lab2_restart.py                           # mục 5.4, dừng rồi chạy lại với checkpoint
.\.venv\Scripts\python.exe scripts\lab2_e1_microbatch.py                     # E1: 4x30 so với 6x20
.\.venv\Scripts\python.exe scripts\lab2_e2_scale.py                          # E2: 1x, 5x, 10x
.\.venv\Scripts\python.exe scripts\lab2_charts.py                            # vẽ biểu đồ từ JSON
```

| Kiểm chứng | Kết quả ngày 2026-12-25 |
| --- | --- |
| source_rows = bronze_rows | 17.544 = 17.544, nội dung khớp hai chiều |
| scale_demo_rows | 175.440 (10x); 263.160 (15x) |
| Streaming | 4 file x 30 event, nhận 120/120 |
| AVG(cnt) lớn nhất | hr = 17 (250,81); weathersit = 1 (152,37) |

Hạn chế: dữ liệu mô phỏng, bản sao không phải quan sát mới, `local[2]` trên một máy không đại diện cho cluster, file source không phải Kafka.

## Dữ liệu và tính minh bạch
- `scripts/generate_data.py` tạo **dữ liệu nhân tạo** theo schema của UCI Bike Sharing với 17.544 quan sát, không truy cập mạng.
- Học viên có thể **thay** `data/raw/hour.csv` bằng dữ liệu thật `hour.csv` của UCI, URL: https://archive.ics.uci.edu/dataset/275/bike-sharing-dataset (CC BY 4.0). Phải nêu dữ liệu thật / mô phỏng trong báo cáo, ghi nguồn.
- `lake/scale_demo` chỉ nhân bản dữ liệu 10 lần để thử nghiệm kỹ thuật; KHÔNG coi là 175 nghìn quan sát độc lập.
- `lab2_stream.py` dùng **file source**; đây là mô phỏng luồng phát sự kiện trên máy local, không phải Kafka production và không chứng minh độ trễ đầu-cuối production.
- **Cảnh báo:** `lab2_stream.py` xóa thư mục `stream/inbox`, `stream/checkpoint`, `lake/stream_bronze` khi chạy lại để có thí nghiệm tái lập. Sao lưu nếu cần.
- `lab3_clean.py` chủ động đưa lỗi vào dữ liệu ở bộ nhớ phục vụ bài tập; dữ liệu đầu vào Bronze không bị sửa.
- `lab4_nn.py` dùng MLP 2 tầng ẩn chạy CPU với scikit-learn, không phải huấn luyện deep learning phân tán.

## Kết quả kiểm tra cơ bản
- `reports/lab1_environment.json`: Spark local; 10.000 bản ghi; 5 nhóm × 2.000.
- `reports/lab2_batch.json`: Bronze bằng số bản ghi CSV; scale_demo = 10 × Bronze.
- `reports/lab2_stream.json`: 4 JSON files; 120 events được Spark tiếp nhận.
- `reports/lab3_quality.json`: thống kê lỗi và số bản ghi Silver.
- `reports/lab4_models.json`: mô hình LR, RF, baseline; RMSE/MAE/R²; tách train/test theo thời gian.
- `reports/lab4_nn.json`: kết quả MLP CPU.
- `reports/lab4_temporal.json`: thống kê dữ liệu động theo năm/tháng.

## Sử dụng trong chấm điểm
Mã nguồn là ví dụ tham chiếu có thể chạy, **không phải đáp án cho điểm tối đa**. Học viên cần giải thích, thực hiện tối thiểu 2 thay đổi được kiểm chứng, kiểm tra đầu ra, phân tích hạn chế và demo được trên máy mình. Xem 4 tài liệu Lab Guide và tài liệu Kế hoạch - Rubric.

## Đóng góp
| Phần | Người thực hiện |
| --- | --- |
| Script gốc, `generate_data.py`, `hour.csv` mô phỏng | Gói Starter của học phần |
| Chọn nguồn dữ liệu, duyệt hướng làm, rà soát mã và báo cáo | Nguyễn Thùy Giang (B26CHHT030) |
| Lab 02: các script mới, phần sửa script Starter, chạy lệnh, chụp ảnh, bản nháp báo cáo | AI hỗ trợ (Claude, Anthropic) |

Khai báo chi tiết theo từng file nằm trong báo cáo PDF của mỗi Lab.

## Tài liệu nguồn
1. Đề cương PTIT Advanced Data Mining 2026 (user-provided).
2. Apache Spark 3.5.10: https://spark.apache.org/docs/3.5.10/
3. Spark Structured Streaming: https://spark.apache.org/docs/3.5.10/structured-streaming-programming-guide.html
4. UCI Bike Sharing: https://archive.ics.uci.edu/dataset/275/bike-sharing-dataset — Fanaee-T, H., 2013, DOI:10.24432/C5W894, CC BY 4.0.

## Deep Learning mở rộng tùy chọn — PyTorch CPU

Có thể cài riêng PyTorch CPU, không thay đổi requirements.txt bắt buộc:

```powershell
.\.venv\Scripts\python.exe -m pip install torch --index-url https://download.pytorch.org/whl/cpu
.\.venv\Scripts\python.exe scripts\lab4_torch_optional.py
```

Mô hình minh họa gồm hai hidden layers (32,16), 100 epochs, chạy CPU; kết quả tại `reports/lab4_torch_optional.json`. **Không cần làm phần này để hoàn thành các yêu cầu cốt lõi.**
