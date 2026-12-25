# Dữ liệu đầu vào

Gói starter bao gồm `data/raw/hour.csv` **dữ liệu mô phỏng, được tạo bằng scripts/generate_data.py** (seed=2026, 17.544 quan sát theo giờ trong 2011-2012). Dữ liệu được thiết kế để chạy thực hành ngoại tuyến và có trường tương tự UCI Bike Sharing; không phải dữ liệu khảo sát thực tế.

Muốn thay bằng dữ liệu thật: truy cập https://archive.ics.uci.edu/dataset/275/bike-sharing-dataset, tải file ZIP và chép `hour.csv` vào `data/raw/hour.csv`; giữ nguyên tên, không chạy generate_data.py --force sau đó. Phải ghi nguồn:
Fanaee-T, H. (2013). Bike Sharing [Dataset]. UCI Machine Learning Repository. DOI: 10.24432/C5W894. License: CC BY 4.0.

File `lake/scale_demo` là dữ liệu bản sao, chỉ để test khả năng xử lý chứ không phải 175.440 quan sát độc lập.

## Lựa chọn của học viên (dùng cho cả 4 Lab)

| Mục | Giá trị |
| --- | --- |
| Nguồn đã chọn | Phương án A: dữ liệu mô phỏng có sẵn trong gói Starter |
| Đường dẫn | `data/raw/hour.csv` |
| Cách tạo | `scripts/generate_data.py`, seed 2026 (file có sẵn, không chạy `--force`) |
| Ngày kiểm tra | 2026-12-18 |
| Số dòng / số cột | 17.544 dòng dữ liệu (không tính dòng tiêu đề) / 17 cột |
| Khoảng thời gian | 2011-01-01 đến 2012-12-31, theo giờ (731 ngày × 24 giờ) |
| Kích thước | 1.260.317 byte |
| Thay đổi đã thực hiện | Không sửa file |
| Giấy phép | Dữ liệu mô phỏng của gói Starter; schema tham chiếu UCI Bike Sharing (CC BY 4.0) |

Dữ liệu này không phải quan sát thật; không suy rộng kết quả thành kết luận về hành vi người dùng thật.

## Dữ liệu sinh ra trong Lab 02

| Thư mục (không commit) | Nguồn gốc | Bản chất |
| --- | --- | --- |
| `lake/bronze` | `hour.csv`, thêm cột `event_ts`, phân vùng `yr`/`mnth` | Mô phỏng, 17.544 dòng |
| `lake/scale_demo`, `lake/scale_demo_15x`, `lake/e2` | Nhân bản `hour.csv` bằng `crossJoin` | Bản sao, không phải quan sát mới |
| `stream/`, `lake/stream_*`, `lake/e1` | 120 dòng đầu của `hour.csv` phát lại thành file JSON | Phát lại, không phải nguồn thời gian thực |

Kiểm tra lại ngày 2026-12-25: `hour.csv` không đổi so với Lab 01 (17.544 dòng, 1.260.317 byte).
