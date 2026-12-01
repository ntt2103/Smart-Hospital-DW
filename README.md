# Smart Hospital Data Warehouse

**Nhóm 04 · Học phần Kho dữ liệu**

## 1. Mục đích bài toán và chức năng đã hoàn thiện

### Mục đích bài toán

Nhóm định nghĩa **bệnh viện thông minh** là bệnh viện mà mọi dữ liệu phát sinh trong quá trình hoạt động đều được sử dụng có ý nghĩa. Mỗi thông tin được thu thập cần giúp trả lời một câu hỏi nghiệp vụ hoặc cung cấp căn cứ cho một quyết định cụ thể.

Từ định nghĩa đó, nhóm xây dựng **kho dữ liệu dùng chung cho bệnh viện**, với mục tiêu đáp ứng nhu cầu thông tin từ lúc người bệnh đặt lịch, đến khám và xét nghiệm cho đến khi bệnh viện cần tổng hợp số liệu để điều hành. Dữ liệu từ các khâu được liên kết theo người bệnh, lượt khám, khoa và thời điểm để phục vụ từng nhóm người dùng.

- **Người bệnh** đặt lịch theo khoa và bác sĩ, tham khảo lịch sử lượt đến để chọn giờ khám, rồi theo dõi tiến trình khám và từng xét nghiệm trên phiếu của mình.
- **Nhân viên bệnh viện** dùng thông tin lịch hẹn để tiếp nhận người bệnh và danh sách chỉ định để theo dõi, cập nhật các công đoạn xét nghiệm.
- **Bác sĩ** xem các lượt khám được phân công, ghi nhận mốc bắt đầu và hoàn tất khám, đồng thời tạo chỉ định xét nghiệm theo từng lượt.
- **Ban giám đốc** xem báo cáo theo khoa và thời gian về lượt khám, thời gian chờ, sử dụng giường, tiến độ xét nghiệm, bệnh thường gặp và chuyển nội trú. Các chỉ số này hỗ trợ bố trí nhân lực, sắp xếp giường và theo dõi hoạt động toàn viện.

PostgreSQL giao dịch (OLTP) ghi nhận thao tác nghiệp vụ. Kho dữ liệu PostgreSQL tích hợp và tổng hợp lịch sử cho gợi ý giờ khám và báo cáo Metabase, còn Kafka chuyển sự kiện cho các chỉ số gần thời gian thực. Phiên bản hiện tại dùng dữ liệu mô phỏng và là **nền tảng ban đầu (baseline)** để bổ sung nguồn dữ liệu, nghiệp vụ và báo cáo trên cùng kiến trúc, với cách tính chỉ số nhất quán giữa các khoa.

### Chức năng đã hoàn thiện

| Chức năng | Kết quả người dùng có thể kiểm tra |
| --- | --- |
| Đăng ký và tiếp nhận | Người bệnh đăng nhập, đặt lịch khám lần đầu hoặc tái khám, chọn khoa và bác sĩ, rồi nhận mã đăng ký. Lễ tân check-in tại quầy. Hệ thống cấp mã bệnh nhân khi tiếp nhận lần đầu và ghi nhận vắng hẹn khi quá giờ hẹn hơn 30 phút mà chưa check-in. |
| Gợi ý khung giờ khám | Khi chọn khoa và ngày khám, người bệnh thấy tối đa ba giờ thường ít lượt đến. Hệ thống tính số lượt check-in trung bình theo giờ trên các ngày cùng thứ trong khoảng lịch sử tối đa 28 ngày. Giao diện hiển thị khoảng ngày thống kê và cho chọn giờ gợi ý đủ điều kiện đặt lịch. |
| Theo dõi tiến trình lượt khám | Lễ tân tiếp nhận, bác sĩ được phân công bắt đầu khám, tạo chỉ định và hoàn tất khám. Nhân viên xét nghiệm cập nhật từng chỉ định qua các mốc lấy mẫu, xử lý và hoàn tất. Người bệnh xem tiến trình khám và trạng thái từng xét nghiệm trên phiếu của tài khoản mình. Hệ thống ghi nhật ký người thực hiện và thời điểm đổi trạng thái. |
| ETL batch và mô hình kho | Trích xuất tăng dần từ OLTP theo watermark, kiểm tra chất lượng và cập nhật kho. Mô hình ROLAP có 5 bảng fact cho lịch hẹn, lượt khám, xét nghiệm, cấp giường và snapshot giường theo ngày, cùng 7 bảng dimension và 2 bảng bridge. |
| Xử lý gần thời gian thực | Đưa sự kiện qua Kafka, loại trùng khi ghi vào kho, rồi tính lượt check-in và số xét nghiệm hoàn tất trong cửa sổ 15 phút. |
| Báo cáo Metabase | Có 8 dashboard hỗ trợ theo dõi vận hành và phân tích nghiệp vụ. Xem [ý nghĩa và cách đọc từng dashboard](#ý-nghĩa-và-cách-đọc-các-dashboard-metabase). |

### Ý nghĩa và cách đọc các dashboard Metabase

| Tên dashboard trong Metabase | Câu hỏi nghiệp vụ | Nội dung và cách đọc |
| --- | --- | --- |
| **Executive Overview** | Khối lượng khám chữa bệnh và mức sử dụng giường ra sao? | Xem tổng lượt khám ngoại trú, lượt nhập viện, xét nghiệm hoàn tất và tỷ lệ sử dụng giường. Ba chỉ số về lượt có biểu đồ theo ngày. Tỷ lệ sử dụng giường lấy tại 00:00 giờ Việt Nam của ngày snapshot được chọn. |
| **Outpatient Operations** | Người bệnh chờ bao lâu và mức vắng hẹn thay đổi thế nào? | Theo dõi lượt khám, thời gian chờ trung bình từ check-in đến lúc bắt đầu khám và tỷ lệ vắng hẹn, kèm xu hướng theo ngày. Tỷ lệ vắng hẹn tính trên số lịch đã phân loại là đến khám hoặc vắng hẹn. |
| **Inpatient & Bed Management** | Khoa sử dụng giường ở mức nào và người bệnh nằm viện bao lâu? | Xem lượt nhập viện theo ngày nhập viện và thời gian nằm viện trung bình theo ngày xuất viện. Mức sử dụng giường được tính bằng tỷ lệ giường có người nằm trên số giường hoạt động tại 00:00 của ngày snapshot. Bảng chi tiết cho biết hai số lượng này theo khoa. |
| **Laboratory & Real-Time** | Xét nghiệm hoàn tất nhanh và đúng hạn đến đâu? Hoạt động gần thời gian thực ra sao? | Theo ngày hoàn tất kết quả, xem số xét nghiệm, thời gian trung bình từ chỉ định đến kết quả (TAT) và tỷ lệ đạt mục tiêu thời gian lưu tại lúc chỉ định. Phần gần thời gian thực đếm lượt check-in và xét nghiệm hoàn tất theo khoa trong cửa sổ 15 phút tính đến mốc cập nhật `as_of` mới nhất. |
| **Bệnh thường gặp theo khoa và độ tuổi** | Chẩn đoán chính nào được ghi nhận nhiều ở mỗi khoa và nhóm tuổi? | Đếm lượt ngoại trú đã hoàn tất có chẩn đoán chính và số mã bệnh đã ghi nhận. Xem 10 bệnh nhiều lượt nhất trong phạm vi lọc, 5 bệnh đứng đầu và tỷ trọng trên tổng số lượt có chẩn đoán chính của từng nhóm khoa và tuổi. Có bảng tra mã và tên bệnh. |
| **Chuyển ngoại trú sang nội trú** | Bao nhiêu lượt khám chuyển sang nội trú và chẩn đoán nào có nhiều lượt chuyển nhất? | Một lượt chuyển là lượt ngoại trú đã hoàn tất có đợt nhập viện liên kết từ thời điểm hoàn tất khám trở đi. Tỷ lệ chuyển tính trên tổng lượt ngoại trú đã hoàn tất trong phạm vi lọc. Có bảng theo khoa, chẩn đoán, nhóm tuổi và biểu đồ 10 chẩn đoán có nhiều lượt chuyển nhất. |
| **Xét nghiệm theo khoa và loại** | Khoa thường chỉ định xét nghiệm nào và công đoạn nào mất nhiều thời gian? | Theo ngày và khoa chỉ định, xem số chỉ định, số hoàn tất, 10 loại được chỉ định nhiều nhất và TAT trung bình. Bảng chi tiết cho biết thời gian chờ lấy mẫu, chờ xử lý và từ lúc bắt đầu xử lý đến kết quả đối với xét nghiệm hoàn tất có đủ mốc cho từng công đoạn. |
| **Lượt đến khám theo thứ** | Thứ nào và khung giờ nào đông để bố trí tiếp nhận? | Đếm lượt check-in ngoại trú và hiển thị trung bình theo thứ, xu hướng từng ngày, phân bố theo giờ và 3 khung giờ đông nhất của thứ được chọn. Trung bình theo thứ tính cả các ngày không có lượt check-in trong khoảng lọc. |

Các dashboard dùng dữ liệu mô phỏng và ngày nghiệp vụ theo giờ Việt Nam. Với báo cáo chẩn đoán, tuổi được tính tại ngày bắt đầu khám và một bệnh nhân có thể được tính ở nhiều lượt khám. Các mã bệnh `SYN-DX-*` là mã của bộ dữ liệu mô phỏng. Thẻ **Freshness và các lần chạy lỗi** hiển thị lần chạy thành công gần nhất và số lần lỗi của từng luồng xử lý.

## 2. Môi trường, phiên bản và cách chạy

### Môi trường và phiên bản

Cài **Docker Compose v2** với Linux containers và dùng trình duyệt để mở các giao diện. Trên Windows, dùng Docker Desktop với WSL 2. Các dịch vụ và thư viện Python chạy trong container. Lần dựng đầu cần truy cập registry Docker và kho gói Python. Dùng `docker compose version` để kiểm tra Compose.

| Thành phần | Phiên bản |
| --- | --- |
| Docker Compose | v2, đã kiểm tra với 2.40.3-desktop.1 |
| PostgreSQL | 16.15 |
| Python | 3.12.15 |
| Apache Airflow | 3.1.8, LocalExecutor |
| Apache Kafka | 3.9.1, một broker KRaft |
| Metabase | 0.64.1 |
| Thư viện Python chính | psycopg 3.2.3, confluent-kafka 2.6.1, jsonschema 4.23.0 |

Phiên bản image và digest nằm trong [.env.example](.env.example). Phiên bản chính xác của các gói Python nằm trong [requirements.lock.txt](infrastructure/python/requirements.lock.txt).

### Cài đặt và khởi động

1. Mở terminal trong thư mục chứa `compose.yaml`. Nếu chưa có `.env`, tạo từ mẫu. Trên Windows PowerShell, dùng lệnh sau.

   ```powershell
   Copy-Item .env.example .env
   ```

   Trên Linux hoặc macOS, dùng lệnh sau.

   ```bash
   cp .env.example .env
   ```

   Giữ thông tin kết nối trong `.env` khớp với dữ liệu nếu dùng lại volume từ lần chạy trước.

2. Để chạy thử với khoảng 900 lượt khám, sửa hai dòng sau trong **.env** trước lần khởi tạo cơ sở dữ liệu trống.

   ```dotenv
   BOOTSTRAP_ENCOUNTERS_PER_DAY=30
   BOOTSTRAP_HORIZON_DAYS=30
   ```

   Mặc định, bộ sinh tạo khoảng 1.080.000 lượt khám trong 180 ngày, từ 06/05 đến 01/11/2026. CSV được sinh khi khởi tạo và lưu trong `artifacts/runtime/dataset-v<version>/`. Với bộ mặc định, quá trình sinh, nạp và biến đổi dữ liệu có thể kéo dài nhiều phút tùy cấu hình máy. Thay kích thước seed trong `.env` chỉ áp dụng khi nguồn OLTP trống.

3. Dựng và khởi động toàn bộ hệ thống.

   ```bash
   docker compose up --build -d
   docker compose ps -a
   docker compose logs --tail=30 app-init kafka-init airflow-init dashboard-init
   ```

   `app-init` áp dụng migration, nạp dữ liệu mô phỏng nếu nguồn trống và chạy ETL nạp kho lần đầu. `kafka-init` tạo topic, `airflow-init` khởi tạo metadata và tài khoản Airflow, còn `dashboard-init` tạo dashboard. Các tác vụ khởi tạo thành công có trạng thái **Exited (0)**. Mở cổng đặt lịch khi dịch vụ `booking` đã chạy và mở Metabase sau khi `dashboard-init` hoàn tất.

### Địa chỉ truy cập và tài khoản

| Giao diện | Địa chỉ mặc định | Tài khoản |
| --- | --- | --- |
| Đặt lịch và tiến trình người bệnh | [localhost:28081](http://localhost:28081) | Chọn **Tạo tài khoản** trên trang người bệnh |
| Tiếp nhận, bác sĩ và xét nghiệm | [localhost:28081/staff](http://localhost:28081/staff) | Tạo tài khoản theo vai trò bằng các lệnh bên dưới |
| Airflow | [localhost:28080](http://localhost:28080) | **admin** và **AIRFLOW_UI_PASSWORD** trong **.env** |
| Metabase | [localhost:23000](http://localhost:23000) | **METABASE_UI_EMAIL** và **METABASE_UI_PASSWORD** trong **.env** |

Các cổng mặc định để kiểm tra dữ liệu là `localhost:56432` cho `hospital_oltp`, `localhost:56433` cho `hospital_dwh` và `localhost:29092` cho Kafka.

#### Tạo tài khoản nhân viên

Khi `booking` đã chạy, tạo ba tài khoản dưới đây. Mỗi lệnh yêu cầu nhập và xác nhận mật khẩu từ 12 đến 128 ký tự. `--doctor-id 1` là mã ví dụ. Xem trường `doctors[].id` để chọn mã của đúng bác sĩ sẽ đặt lịch. [Danh mục khoa và bác sĩ](http://localhost:28081/api/catalogs)

```bash
docker compose exec booking python -m booking.auth create-staff tiep-nhan RECEPTION
docker compose exec booking python -m booking.auth create-staff bac-si DOCTOR --doctor-id 1
docker compose exec booking python -m booking.auth create-staff xet-nghiem LAB
```

Mỗi hồ sơ trình duyệt giữ một phiên đăng nhập. Dùng hai hồ sơ trình duyệt nếu muốn xem cổng người bệnh và cổng nhân viên song song. Trong cổng nhân viên, đăng xuất rồi đăng nhập bằng tài khoản tương ứng để đổi vai trò.

### Chạy thử gợi ý giờ và theo dõi tiến trình

1. **Người bệnh** đăng nhập, chọn khoa và ngày để xem **Khung giờ thường ít đông**, khoảng lịch sử và số lượt check-in trung bình. Chọn bác sĩ khớp với tài khoản đã tạo rồi đặt lịch và giữ mã đăng ký. Có thể chọn giờ hẹn sớm nhất mà biểu mẫu cho phép để thử tiếp nhận trong cùng buổi.
2. **Lễ tân** đăng nhập cổng nhân viên, tìm theo mã đăng ký và check-in trong khoảng 30 phút trước đến 30 phút sau giờ hẹn. Nếu chưa tới cửa sổ tiếp nhận, tải lại danh sách khi tới giờ.
3. **Bác sĩ** mở lượt khám được phân công và chọn **Bắt đầu khám**. Chọn loại xét nghiệm và bấm **Tạo chỉ định** trước khi bấm **Hoàn tất khám**.
4. **Nhân viên xét nghiệm** mở chỉ định và lần lượt cập nhật mốc lấy mẫu, bắt đầu xử lý và hoàn tất.
5. **Người bệnh** mở lại **Lịch khám của tôi**, chọn đúng phiếu rồi bấm **Kiểm tra lại**. Phiếu hiển thị tiến trình khám và trạng thái của từng chỉ định.

### Kiểm tra kho dữ liệu và báo cáo

- **Metabase** dùng bộ lọc ngày tương ứng với dữ liệu mô phỏng đã nạp. Chọn dashboard theo câu hỏi cần kiểm tra trong mục [Ý nghĩa và cách đọc các dashboard Metabase](#ý-nghĩa-và-cách-đọc-các-dashboard-metabase). Hai chỉ số gần thời gian thực có thể bằng 0 khi chưa có sự kiện phù hợp trong cửa sổ cập nhật.
- **Airflow** có hai DAG được tạm dừng khi tạo mới. Bật `hospital_batch` để cập nhật kho mỗi giờ và `hospital_near_rt` để làm mới chỉ số gần thời gian thực mỗi 5 phút. Có thể chạy các job tương ứng ngay từ terminal.

```bash
docker compose run --rm app-init python -m batch_pipeline.jobs.batch --mode incremental
docker compose run --rm app-init python -m batch_pipeline.jobs.near_rt
```

### Kiểm thử và dừng dịch vụ

```bash
# Chạy unit test
docker compose run --rm app-init python -m unittest discover -s tests -p 'test_*.py'

# Kiểm tra gợi ý giờ, đặt lịch, tiến trình, phân quyền và Kafka trên hệ thống đang chạy
docker compose exec -T booking python tests/integration_care_workflow.py
```

Để tạo sự kiện mô phỏng cho báo cáo, chạy `docker compose run --rm app-init python -m streaming.producer --count 1 --full-journey`. Trên Windows, có thể tạo ba lịch hẹn mô phỏng qua API bằng `.\scripts\demo-registrations.ps1 -Count 3 -DurationSeconds 0`.

Dùng `docker compose down` để dừng dịch vụ và giữ dữ liệu trong named volumes. Lệnh `docker compose down -v` xóa các volume và dữ liệu của dự án.

## 3. Cấu trúc thư mục và tệp quan trọng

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
│   ├── booking/                      Trang người bệnh, khu vực nhân viên, API và outbox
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

**Luồng batch**

```mermaid
flowchart LR
    OLTP["PostgreSQL OLTP<br/>Dữ liệu giao dịch"]
    subgraph DWH["Kho dữ liệu PostgreSQL"]
        RAW["raw.source_rows<br/>Bản ghi trích xuất"]
        STG["stg<br/>Bảng trung gian"]
        DW["dw<br/>Fact, dimension và bridge"]
        MART["mart<br/>View chỉ số nghiệp vụ"]
        RAW --> STG
        STG -->|"Biến đổi dữ liệu"| DW
        DW --> MART
    end
    BI["Metabase<br/>Dashboard báo cáo"]
    OLTP -->|"Trích xuất theo watermark"| RAW
    MART --> BI
```

Luồng sự kiện đi từ **outbox hoặc producer mô phỏng → Kafka → consumer → raw.events → job near-RT → Metabase**.

| Phần cần xem | Tệp để bắt đầu |
| --- | --- |
| Cổng đặt lịch và khu vực nhân viên | [Trang người bệnh](src/booking/index.html), [xử lý giao diện người bệnh](src/booking/patient.js), [trang nhân viên](src/booking/staff.html), [API](src/booking/service.py) |
| Tài khoản, tiếp nhận và tiến trình | [Xác thực](src/booking/auth.py), [check-in và outbox](src/booking/reception.py), [nghiệp vụ khám và xét nghiệm](src/booking/care.py), [migration tài khoản và nhật ký](sql/migrations/020_care_workflow.sql) |
| Gợi ý khung giờ khám | [Truy vấn gợi ý giờ](src/booking/arrivals.py), [view tổng hợp lượt đến theo giờ](sql/migrations/017_outpatient_arrivals_hourly.sql) |
| Khởi tạo và xử lý dữ liệu | [Job khởi tạo](src/operations/bootstrap.py), [job batch](src/batch_pipeline/jobs/batch.py), [SQL biến đổi batch](sql/warehouse/transformations/batch.sql), [job near-RT](src/batch_pipeline/jobs/near_rt.py) |
| Dashboard Metabase | [Cấu hình dashboard](src/analytics/provision.py), [truy vấn chẩn đoán, chuyển nội trú và xét nghiệm](src/analytics/patient_care.py) |
| Kiểm thử từ đặt lịch đến xét nghiệm | [Kiểm thử tích hợp](tests/integration_care_workflow.py) |

## 4. Thành viên và phân công công việc

| STT | Họ và tên | MSSV | Vai trò chính | Công việc được giao |
| --- | --- | --- | --- | --- |
| 1 | Nguyễn Văn Tiến | B23DCKD068 | Nghiệp vụ và dữ liệu nguồn | Phân tích nghiệp vụ bệnh viện, mô hình dữ liệu nguồn và ERD. |
| 2 | Nguyễn Quang Minh | B23DCKD044 | Kho dữ liệu và ETL | Thiết kế kho đa chiều, xây dựng luồng xử lý batch và kiểm soát chất lượng dữ liệu. |
| 3 | Lê Phi Trường | B23DCKD074 | Báo cáo và kiểm chứng | Tổ chức báo cáo nghiệp vụ, KPI, dashboard, kiểm chứng và đánh giá. |
| 4 | Nguyễn Thành Trung | B23DCKD072 | Ứng dụng và luồng sự kiện | Phát triển đăng ký, tiếp nhận, luồng sự kiện và phân tích gần thời gian thực. |
