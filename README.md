# Smart Hospital Data Warehouse

**Nhóm 04 · Học phần Kho dữ liệu**

Dự án xây dựng kho dữ liệu phục vụ phân tích hoạt động khám chữa bệnh trên dữ liệu mô phỏng. PostgreSQL tách riêng cơ sở dữ liệu giao dịch và kho dữ liệu để có thể theo dõi lượt khám, thời gian chờ, giường bệnh và tiến độ xét nghiệm.

## Chức năng đã hoàn thiện

- **Đăng ký và tiếp nhận** hỗ trợ khám lần đầu, tái khám, chọn khoa và bác sĩ, xác nhận lịch và check-in ở quầy. Hệ thống cấp mã bệnh nhân khi tiếp nhận lần đầu và ghi nhận vắng hẹn khi quá giờ hẹn hơn 30 phút.
- **ETL batch** trích xuất dữ liệu từ PostgreSQL OLTP, kiểm tra chất lượng và cập nhật kho theo watermark. Kho dùng mô hình ROLAP với 5 fact cho lịch hẹn, lượt khám, xét nghiệm, cấp giường và snapshot giường theo ngày, cùng 7 dimension và 2 bridge.
- **Xử lý gần thời gian thực** gửi sự kiện qua Kafka, loại trùng khi ghi vào kho và tính số lượt check-in, số xét nghiệm hoàn tất trong cửa sổ 15 phút.
- **Báo cáo Metabase** gồm 8 dashboard cho tổng quan, ngoại trú, nội trú và giường, xét nghiệm và gần thời gian thực, bệnh thường gặp theo khoa và độ tuổi, chuyển ngoại trú sang nội trú, xét nghiệm theo khoa và loại, lượt đến khám theo thứ và giờ.

## Môi trường

Cài **Docker Compose v2** với Linux containers. Trên Windows, dùng Docker Desktop với WSL 2. Các dịch vụ và thư viện chạy trong container. Lần dựng đầu cần truy cập registry Docker và kho gói Python.

| Thành phần | Phiên bản trong gói |
| --- | --- |
| PostgreSQL | 16.15 |
| Python | 3.12.15 |
| Apache Airflow | 3.1.8, LocalExecutor |
| Apache Kafka | 3.9.1, một broker KRaft |
| Metabase | 0.64.1 |
| Thư viện Python chính | psycopg 3.2.3, confluent-kafka 2.6.1, jsonschema 4.23.0 |

Image và digest nằm trong [.env.example](.env.example). Các phiên bản Python đầy đủ nằm trong [requirements.lock.txt](infrastructure/python/requirements.lock.txt).

## Cài đặt và chạy

1. Giải nén gói và mở terminal trong thư mục chứa **compose.yaml**. Nếu chưa có **.env**, tạo từ mẫu.

   ```powershell
   Copy-Item .env.example .env
   ```

   Trên Linux hoặc macOS, dùng **cp .env.example .env**. Mẫu có tài khoản dành cho demo local. Giữ thông tin đăng nhập khớp với dữ liệu nếu dùng lại volume cũ.

2. Để chạy thử với khoảng 900 lượt khám, sửa hai dòng sau trong **.env** trước lần khởi tạo cơ sở dữ liệu trống.

   ```dotenv
   BOOTSTRAP_ENCOUNTERS_PER_DAY=30
   BOOTSTRAP_HORIZON_DAYS=30
   ```

   Mặc định, bộ sinh tạo khoảng 1.080.000 lượt khám trong 180 ngày, từ 06/05 đến 01/11/2026. Gói có bộ sinh xác định theo seed, hợp đồng sự kiện, 15 sự kiện JSON mẫu và fixture kiểm thử. CSV được sinh khi chạy và lưu trong **artifacts/runtime/**. Với bộ mặc định, quá trình sinh, nạp và biến đổi dữ liệu có thể kéo dài nhiều phút tùy cấu hình máy. Thay kích thước seed trong **.env** chỉ có tác dụng với nguồn trống.

3. Dựng và khởi động toàn bộ hệ thống.

   ```bash
   docker compose up --build -d
   docker compose ps -a
   docker compose logs -f app-init dashboard-init
   ```

   **app-init** tạo schema, chạy migration, nạp dữ liệu mô phỏng và chạy ETL đầu tiên. **kafka-init** tạo topic, **airflow-init** cài metadata và tài khoản, **dashboard-init** tạo dashboard. Các dịch vụ khởi tạo hoàn thành với trạng thái **Exited (0)**. Nhấn **Ctrl+C** để thoát lệnh xem log, các container vẫn chạy nền.

## Chạy thử và kiểm tra

| Giao diện | Địa chỉ mặc định | Tài khoản |
| --- | --- | --- |
| Đăng ký khám và quầy tiếp nhận | [localhost:28081](http://localhost:28081) | Mở trực tiếp |
| Airflow | [localhost:28080](http://localhost:28080) | **admin** và **AIRFLOW_UI_PASSWORD** trong **.env** |
| Metabase | [localhost:23000](http://localhost:23000) | **METABASE_UI_EMAIL** và **METABASE_UI_PASSWORD** trong **.env** |

Nếu cần kết nối SQL từ máy, dùng **localhost:56432** cho **hospital_oltp** và **localhost:56433** cho **hospital_dwh**. Cổng Kafka là **localhost:29092**.

1. Mở giao diện đăng ký, tạo lịch khám bằng tên mô phỏng và kiểm tra mã lịch hẹn. Quầy tiếp nhận cho check-in trong khoảng 30 phút trước đến 30 phút sau giờ hẹn. Check-in ghi sự kiện vào outbox để chuyển sang Kafka.
2. Mở Metabase sau khi **dashboard-init** hoàn tất và xem dữ liệu ngoại trú, nội trú hoặc xét nghiệm theo khoảng ngày mô phỏng. Chỉ số gần thời gian thực dùng thời điểm **as_of** và có thể bằng 0 nếu cửa sổ hiện tại chưa có sự kiện phù hợp.
3. Trong Airflow, bật **hospital_batch** và **hospital_near_rt** để chạy theo lịch mỗi giờ và mỗi 5 phút. Hai DAG ở trạng thái tạm dừng khi tạo mới. Có thể thử từng luồng và chạy unit test từ terminal.

```bash
# Sinh một hành trình khám và xét nghiệm mô phỏng
docker compose run --rm app-init python -m streaming.producer --count 1 --full-journey

# Cập nhật kho theo hai luồng
docker compose run --rm app-init python -m batch_pipeline.jobs.batch --mode incremental
docker compose run --rm app-init python -m batch_pipeline.jobs.near_rt

# Chạy unit test
docker compose run --rm app-init python -m unittest discover -s tests -p 'test_*.py'

# Dừng dịch vụ và giữ named volumes
docker compose down
```

Trên Windows, có thể tạo ba lịch hẹn demo qua API bằng **.\scripts\demo-registrations.ps1 -Count 3 -DurationSeconds 0** khi dịch vụ đăng ký đã sẵn sàng. Lệnh **docker compose down -v** xóa các volume và dữ liệu của dự án.

## Cấu trúc mã nguồn

```text
.
├── README.md                         Hướng dẫn chạy và kiểm tra
├── compose.yaml                      Điểm chạy toàn bộ hệ thống
├── .env.example                      Cấu hình demo, cổng và phiên bản image
├── infrastructure/
│   ├── docker/                       Dockerfile ứng dụng và Airflow
│   ├── postgres/init-meta.sh         Tạo database metadata cho Airflow và Metabase
│   └── python/                       Danh sách và lock thư viện Python
├── src/
│   ├── booking/                      Giao diện, API đăng ký, tiếp nhận và outbox
│   ├── data_sources/                 Bộ sinh dữ liệu mô phỏng và trình nạp OLTP
│   ├── data_quality/                 Kiểm tra chất lượng dữ liệu
│   ├── batch_pipeline/               DAG Airflow, job batch và near-RT
│   ├── streaming/                    Kafka producer, consumer, schema và sự kiện mẫu
│   ├── analytics/                    Truy vấn chỉ số và cấu hình dashboard Metabase
│   └── operations/                   Khởi tạo, quản trị và đo hiệu năng
├── sql/
│   ├── design/                       DDL nguồn, ingestion, warehouse và KPI
│   ├── migrations/                   Thay đổi schema theo thứ tự triển khai
│   ├── warehouse/                    DDL hỗ trợ và SQL biến đổi dữ liệu
│   └── benchmarks/                   Truy vấn đo hiệu năng
├── scripts/                          Script demo nghiệp vụ
└── tests/                            Unit test, integration test và fixture
```

Luồng batch đi từ **OLTP → raw → stg → dw → mart → Metabase**. Luồng sự kiện đi từ **outbox hoặc producer mô phỏng → Kafka → consumer → raw.events → job near-RT → Metabase**. Bắt đầu đọc ở [job khởi tạo](src/operations/bootstrap.py), [job batch](src/batch_pipeline/jobs/batch.py) và [job near-RT](src/batch_pipeline/jobs/near_rt.py).

## Thành viên và phân công

| Họ và tên | Mã sinh viên | Phần việc |
| --- | --- | --- |
| Nguyễn Văn Tiến | B23DCKD068 | Phân tích nghiệp vụ bệnh viện, mô hình dữ liệu nguồn và ERD. |
| Nguyễn Quang Minh | B23DCKD044 | Thiết kế kho đa chiều, xây dựng luồng xử lý batch và chất lượng dữ liệu. |
| Lê Phi Trường | B23DCKD074 | Phát triển đăng ký/tiếp nhận, luồng sự kiện và phân tích gần thời gian thực. |
| Nguyễn Thành Trung | B23DCKD072 | Tổ chức báo cáo nghiệp vụ, KPI, dashboard, kiểm chứng và đánh giá. |
