# Tổng hợp cập nhật trong phiên — Smart Hospital DW

**Ngày cập nhật:** 16/11/2026

## 1. Cập nhật gì so với trước?

| Hạng mục | Trước phiên | Hiện tại |
|---|---|---|
| Danh mục bệnh | Bộ lịch sử có 100 mã `SYN-DX-*` với tên mẫu tiếng Anh. | Bộ sinh mới tạo 120 mã nội bộ với tên tiếng Việt. Dashboard chính tra tên tiếng Việt cho 100 mã của bộ lịch sử. |
| Danh mục khoa | Bảng nguồn lưu tên `Synthetic Department ...`, còn form đặt lịch hiển thị tên tiếng Việt từ danh mục của ứng dụng. | Đã đổi tên 10 khoa trực tiếp tại nguồn theo đúng ID và tên trên form. Batch đồng bộ sang kho. Các bảng theo khoa trên Metabase dùng tên từ kho. |
| Danh mục xét nghiệm | Tên mẫu dạng `Synthetic Test ...`. | Đã đổi tên 20 loại xét nghiệm trực tiếp ở nguồn. Bộ sinh cũng ghi tên tiếng Việt khi tạo dữ liệu mới. |
| Phân bố dữ liệu | Mã bệnh lịch sử được gán theo vòng lặp. Các loại xét nghiệm gần như được chọn đồng xác suất và lượt khám theo ngày khá đồng đều. | Bộ sinh dùng trọng số khác nhau theo khoa cho chẩn đoán và xét nghiệm. Số lượt ngoại trú thay đổi theo thứ và giữa các ngày cùng thứ. |
| Phân tích bệnh và nhập viện | Dashboard ngoại trú tập trung vào lượt khám, thời gian chờ và vắng hẹn. | Có bảng bệnh thường gặp theo khoa, nhóm tuổi và báo cáo chuyển từ ngoại trú sang nội trú sau khám. |
| Phân tích xét nghiệm | Có chỉ số xét nghiệm tổng hợp và theo dõi gần thời gian thực. | Có dashboard riêng theo khoa chỉ định, loại xét nghiệm và thời gian trung bình từng công đoạn. |
| Lượt đến khám | Có biểu đồ theo ngày. | Có thống kê từng thứ trong tuần, biểu đồ theo giờ và bảng ba khung giờ đông nhất. |

### Báo cáo đối chiếu chẩn đoán đã được thay thế

Đầu phiên, dashboard **Đối chiếu chẩn đoán ngoại trú** so sánh mã ban đầu và mã chính ghi sau khám. Bộ demo mới có đủ hai mã, với **3.122 trên 4.038 lượt** trùng mã (**77,32%**) trong kỳ 21/09–01/11/2026. Bộ lịch sử trên Metabase chính thiếu các cặp mã nên dashboard ban đầu hiện `null` và bảng trống.

Khi xử lý tình trạng đó, job `legacy_diagnosis_demo` xác thực bộ seed v5 bằng biên nhận nạp dữ liệu, nạp tên bệnh tiếng Việt và tạo số đếm trùng hoặc khác mã mô phỏng theo ngày, khoa và bệnh. Trong kỳ 06/05–14/10/2026, chế độ **Mô phỏng bổ sung** từng hiển thị **697.960 trên 931.873 lượt** trùng mã (**74,90%**). Hai con số này là kết quả của các bộ dữ liệu mô phỏng khác nhau. [Job mô phỏng v5](src/operations/legacy_diagnosis_demo.py)

Sau khi chốt phạm vi nghiệp vụ, dashboard cũ được thay bằng **Bệnh thường gặp theo khoa và độ tuổi**, giữ địa chỉ `/dashboard/6`. Các thẻ tỷ lệ trùng mã cũ đã được đưa vào lưu trữ trên Metabase.

## 2. Danh mục và dữ liệu nằm ở đâu?

| Dữ liệu | Nơi lưu và cách xử lý |
|---|---|
| Mã và tên bệnh | `hospital_oltp.public.diagnoses` lưu `diagnosis_id`, `diagnosis_code`, `diagnosis_name`. Batch đưa danh mục vào `hospital_dwh.dw.dim_diagnosis`. Với tên mẫu của bộ cũ, `mart.diagnosis_catalog` tra `diagnosis_code` trong `dw.demo_diagnosis_names` để lấy tên tiếng Việt. Ví dụ `SYN-DX-001` là **Tăng huyết áp nguyên phát**. Các dòng mới do bộ sinh tạo ghi tên tiếng Việt ngay ở nguồn. |
| Tên khoa | Đổi trực tiếp `hospital_oltp.public.departments.department_name`, giữ ID và mã `DEP-01` đến `DEP-10`. Batch cập nhật `dw.dim_department`, rồi Metabase đọc qua `mart.departments`. |
| Tên xét nghiệm | Đổi trực tiếp `hospital_oltp.public.lab_test_types.test_name`, giữ ID và `test_code`. Batch đưa tên sang `dw.dim_lab_test_type`. |
| Chẩn đoán ban đầu | Thêm `public.encounters.preliminary_diagnosis_id`, tham chiếu danh mục bệnh ở nguồn. `raw.source_rows` giữ giá trị trong JSON nguồn. `stg.encounters` lưu cùng ID dưới dạng cột có kiểu. `dw.fact_encounter` lưu `preliminary_diagnosis_sk`, là khóa nội bộ tra từ `dw.dim_diagnosis`. |
| Chẩn đoán chính | Dùng quan hệ `public.encounter_diagnoses` và `dw.bridge_encounter_diagnosis` cùng các cột `is_primary`, `is_active`, `recorded_at`. Bộ sinh mới ghi mã chính cho lượt ngoại trú tại thời điểm hoàn tất khám. |
| Ngày và giờ check-in | Dùng `checked_in_at` kiểu `TIMESTAMPTZ` đã có. `checked_in_date_key` nối với `dw.dim_date`. View `mart.outpatient_arrivals_hourly` đổi timestamp sang giờ Việt Nam rồi tính `arrival_hour`. Ví dụ `02:34 UTC` thành `09:34` giờ Việt Nam và được tính vào khung 09:00–10:00. |
| Dữ liệu nạp nối tiếp | Job `outpatient_workload` dùng các danh mục có sẵn, tạo lượt khám, liên kết bác sĩ, chẩn đoán và chỉ định xét nghiệm cho một khoảng trống sau bộ lịch sử. Job ghi biên nhận trong `_seed.outpatient_workloads` để chạy lại cùng cấu hình mà vẫn dùng kỳ đã nạp. |

**Tên 10 khoa theo mã:** `DEP-01` Nội tổng quát, `DEP-02` Ngoại tổng quát, `DEP-03` Tim mạch, `DEP-04` Nhi khoa, `DEP-05` Sản phụ khoa, `DEP-06` Tai Mũi Họng, `DEP-07` Mắt, `DEP-08` Da liễu, `DEP-09` Cơ Xương Khớp, `DEP-10` Tiêu hóa.

Ánh xạ tên bệnh ở kho được chọn để giữ danh mục nguồn của bộ lịch sử và đổi cách hiển thị trên dashboard. Nếu chuyển sang cập nhật tên bệnh trực tiếp tại OLTP, cần sửa điều kiện nhận diện `Synthetic diagnosis ...` trong job mô phỏng v5 nếu còn dùng job đó, rồi chạy batch đồng bộ tên sang kho.

[Migration chẩn đoán ban đầu](sql/migrations/015_source_preliminary_diagnosis.sql) · [Danh mục bệnh trong mart](sql/migrations/018_diagnosis_reporting_sources.sql) · [Danh mục khoa](src/data_sources/department_catalog.py) · [Danh mục xét nghiệm](src/data_sources/generator/lab_catalog.py)

Sơ đồ nguồn và sơ đồ DW đã bổ sung quan hệ khóa ngoại cho chẩn đoán ban đầu. Mô hình DW có 5 fact vật lý, 7 dimension và 2 bridge. [ERD nguồn](docs/diagrams/oltp_erd.mmd) · [Sơ đồ DW](docs/diagrams/dw_star_schema.mmd)

## 3. Dữ liệu đi từ nguồn lên dashboard thế nào?

```mermaid
flowchart TD
    O["OLTP · Lưu lượt khám và chỉ định"]
    R["RAW · Lưu dữ liệu trích xuất dạng JSON"]
    S["STG · Chuẩn hóa kiểu cột, giữ dòng hiện hành"]
    D["DW · Gắn danh mục, tạo fact theo lượt"]
    M["MART · Tổng hợp theo ngày, khoa, tuổi hoặc loại xét nghiệm"]
    B["METABASE · Lọc và hiển thị số liệu"]
    O -->|Airflow chạy batch| R
    R --> S --> D --> M --> B
```

Khi được bật lịch, Airflow chạy batch mỗi giờ. Batch incremental chọn dữ liệu theo watermark của từng bảng, đọc lùi 120 phút để lấy lại thay đổi quanh mốc lần trước, rồi upsert staging theo khóa nguồn. Job kiểm tra chất lượng, đối soát nguồn với staging và tính fact trước khi commit dữ liệu cùng watermark. Nếu lỗi trước commit, lần chạy được rollback và thông tin lỗi được ghi ở `ops`. Các view `mart` đọc dữ liệu kho đã commit. [Job batch](src/batch_pipeline/jobs/batch.py) · [SQL biến đổi warehouse](sql/warehouse/transformations/batch.sql)

Nhánh gần thời gian thực nhận sự kiện qua Kafka và consumer vào `raw.events`. Job `hospital_near_rt` chạy mỗi 5 phút khi được bật lịch và tính số check-in, xét nghiệm hoàn tất trong cửa sổ 15 phút cho `mart.realtime_department_snapshot`. Các dashboard nghiệp vụ trong mục tiếp theo dùng nhánh batch. [Job near-RT](src/batch_pipeline/jobs/near_rt.py)

## 4. Dashboard hiện tại và cách tính

Các khoảng ngày tính cả hai đầu theo giờ Việt Nam (`Asia/Ho_Chi_Minh`). Bộ lọc **Mã khoa** dùng ID khoa. Khi để trống, truy vấn gộp các khoa trong phạm vi báo cáo. [Cấu hình bộ lọc và dashboard](src/analytics/provision.py)

| Dashboard trên Metabase chính | Ngày mặc định | Nội dung và mẫu số |
|---|---|---|
| [Bệnh thường gặp theo khoa và độ tuổi](http://localhost:23000/dashboard/6) | 03/11–15/11/2026 | Đếm lượt ngoại trú đã hoàn tất có **chẩn đoán chính còn hiệu lực**, mỗi lượt tính theo một mã chính. Top 5 trong từng khoa và nhóm tuổi. Tỷ trọng bệnh bằng `số lượt có mã bệnh đó ÷ tổng lượt có chẩn đoán chính trong nhóm × 100`. Tuổi tính tại ngày bắt đầu khám. |
| [Chuyển ngoại trú sang nội trú](http://localhost:23000/dashboard/8) | 06/05–01/11/2026 | Một lượt chuyển có đợt nội trú liên kết qua `parent_encounter_id` và giờ nhập viện từ lúc hoàn tất khám ngoại trú trở đi. Tỷ lệ bằng `số lượt ngoại trú chuyển ÷ số lượt ngoại trú đã hoàn tất trong cùng nhóm × 100`. Ngày, khoa và chẩn đoán lấy từ lượt ngoại trú. Thiếu mã chính được gom vào **Chưa ghi chẩn đoán chính**. |
| [Xét nghiệm theo khoa và loại](http://localhost:23000/dashboard/9) | 03/11–15/11/2026 | **Lượt chỉ định** đếm từng phiếu theo ngày và khoa chỉ định. **TAT** là số phút từ chỉ định đến có kết quả. Trung bình bằng tổng phút chia cho số xét nghiệm hoàn tất có thời gian hợp lệ. Ba công đoạn bổ sung là **chờ lấy mẫu**, **chờ bắt đầu xử lý** và **xử lý đến kết quả**, mỗi khoảng có mẫu số riêng theo các mốc thời gian hợp lệ. |
| [Lượt đến khám theo thứ](http://localhost:23000/dashboard/7) | 03/11–15/11/2026 | Mỗi encounter ngoại trú có `checked_in_at` đóng góp một lượt. Một người đến nhiều lần được tính theo số encounter. Báo cáo nhóm theo ngày, thứ và khung giờ check-in. |

**Nhóm tuổi đã duyệt:** 0–12, 13–17, 18–39, 40–59, từ 60 tuổi và **Chưa rõ tuổi**. [Mart ngoại trú và xét nghiệm](sql/migrations/019_outpatient_lab_analytics.sql) · [Truy vấn dashboard bệnh, nhập viện và xét nghiệm](src/analytics/patient_care.py)

**Cách đọc dashboard lượt đến khám**

- Biểu đồ từng ngày điền 0 cho ngày không có lượt. Trung bình theo thứ bằng tổng lượt của thứ đó chia cho số ngày lịch thuộc thứ đó, kể cả ngày có 0 lượt. **Ít nhất** và **Nhiều nhất** lấy ngày có số lượt thấp nhất và cao nhất trong cùng thứ.
- Trung bình theo giờ bằng tổng lượt trong khung một giờ chia cho số ngày thuộc **Thứ xem theo giờ**. Bộ lọc này mặc định là Thứ Hai và áp dụng cho hai thẻ theo giờ.
- Xếp hạng giờ cao điểm theo tổng lượt giảm dần. Nếu bằng nhau, khung bắt đầu sớm hơn đứng trước. Ví dụ trong demo ban đầu, khung 09:00–10:00 có `261 ÷ 6 = 43,5` lượt trung bình mỗi Thứ Hai. [Mart theo giờ](sql/migrations/017_outpatient_arrivals_hourly.sql) · [Truy vấn lượt đến khám](src/analytics/clinical.py)

Thẻ **Freshness và các lần chạy lỗi** lấy thời điểm kết thúc lần chạy thành công gần nhất và đếm các lần chạy lỗi theo từng pipeline trên toàn bộ lịch sử `ops.pipeline_runs`. [View theo dõi pipeline](sql/warehouse/ddl/batch_helpers.sql)

## 5. Kết quả đã kiểm tra

### Kỳ mô phỏng phân bổ theo khoa, 03/11–15/11/2026

Bộ sinh v9 lấy mẫu theo trọng số riêng cho từng khoa. Trong **13 ngày** có **7.800 lượt ngoại trú**, **21.840 chỉ định xét nghiệm** và **223–1.147 lượt check-in/ngày**. Ba dashboard bệnh thường gặp, xét nghiệm và lượt đến khám mở mặc định ở kỳ này. Kỳ lịch sử vẫn xem được bằng bộ lọc ngày. [Trọng số mô phỏng](src/data_sources/generator/case_mix.py) · [Lệnh nạp bổ sung](src/operations/outpatient_workload.py)

| Khoa | Loại xét nghiệm dẫn đầu | Loại đứng thứ hai |
|---|---|---|
| Nội tổng quát (mã 1) | Công thức máu toàn bộ — 1.315 lượt | Đường huyết — 760 lượt |
| Tim mạch (mã 3) | Nồng độ troponin tim — 903 lượt | Điện giải đồ — 512 lượt |
| Nhi khoa (mã 4) | Công thức máu toàn bộ — 908 lượt | Protein phản ứng C (CRP) — 497 lượt |
| Tiêu hóa (mã 10) | Xét nghiệm men gan AST — 444 lượt | Xét nghiệm men gan ALT — 266 lượt |

Khi kiểm tra trước cập nhật, số chỉ định từng loại ở Tim mạch nằm trong khoảng **18.649–19.102**. Trong kỳ mô phỏng mới, loại đứng đầu có **903 lượt** và loại đứng thứ 10 có **53 lượt**. Số liệu mới đã được đối chiếu với bảng nguồn khi đổi bộ lọc khoa. [Mở kỳ mới cho Tim mạch](http://localhost:23000/dashboard/9?department=3&start=2026-11-03&end=2026-11-15)

### Các kỳ trước đã đối chiếu

| Kỳ và môi trường | Kết quả |
|---|---|
| Metabase chính, 06/05–01/11/2026 | **1.038.462 lượt có chẩn đoán chính** thuộc **100 mã bệnh**. **24.868 trên 1.038.462 lượt ngoại trú** chuyển sang nội trú sau khám, tương đương **2,39%**. Có **3.024.000 chỉ định**, **2.815.016 lượt xét nghiệm hoàn tất** và TAT trung bình **92,1 phút**. |
| Demo cổng 23001, 21/09–01/11/2026 | **4.038 lượt ngoại trú**, **98 lượt chuyển nội trú** (**2,43%**). Có **11.760 chỉ định**, **10.946 lượt xét nghiệm hoàn tất** và TAT trung bình **92,1 phút**. Lượt đến khám dao động **37–182 lượt/ngày**. Trong 6 ngày Thứ Hai, ba khung đông nhất là 09:00–10:00 (**261 lượt**), 08:00–09:00 (**258 lượt**) và 10:00–11:00 (**186 lượt**). |

Đã chạy **61 unit test** và **28 kiểm tra SQL** trong phiên. Đã đối chiếu tên của **10 khoa** giữa OLTP, kho, form đặt lịch và các bảng Metabase. Đã kiểm tra **20 tên xét nghiệm tiếng Việt** từ nguồn lên dashboard, cùng bộ lọc khoa, tuổi, ngày, thứ và dữ liệu lịch sử. Metabase chính (cổng 23000) và bản demo (cổng 23001) dùng chung định nghĩa truy vấn.

## 6. Tra cứu và chạy lại

Trong DBeaver, dùng kết nối **`hospital_oltp`** để xem danh mục gốc.

```sql
SELECT department_id, department_code, department_name FROM public.departments ORDER BY department_id;
SELECT lab_test_type_id, test_code, test_name FROM public.lab_test_types ORDER BY lab_test_type_id;
```

Dùng kết nối **`hospital_dwh`** để xem tên bệnh tiếng Việt mà dashboard sử dụng kèm ID nguồn.

```sql
SELECT d.diagnosis_id, c.diagnosis_code, c.diagnosis_name
FROM dw.dim_diagnosis AS d
JOIN mart.diagnosis_catalog AS c USING (diagnosis_code)
ORDER BY d.diagnosis_id;
```

Trên môi trường Docker Compose đã khởi động, chạy `app-init` để áp dụng migration. Các lệnh tiếp theo cập nhật tên mẫu, nạp thêm một khoảng demo đủ điều kiện nếu cần, rồi đồng bộ kho và Metabase.

```powershell
docker compose run --rm --no-deps app-init
docker compose run --rm --no-deps app-init python -m operations.department_catalog
docker compose run --rm --no-deps app-init python -m operations.lab_catalog
docker compose run --rm --no-deps app-init python -m operations.outpatient_workload --start 2026-11-03 --end 2026-11-15
docker compose run --rm --no-deps app-init python -m batch_pipeline.jobs.batch --mode incremental
docker compose run --rm --no-deps dashboard-init
```

## 7. Các đề xuất nghiệp vụ đã trao đổi

- **Mục theo dõi quy trình khám và ra quyết định của bác sĩ** được tạm hoãn theo phạm vi đã chốt. Phần đã đề xuất là ghi riêng thời điểm ra quyết định và hướng xử lý để đo thời gian từng bước.
- **Góc nhìn người đi khám** đã đề xuất xác nhận lịch và hướng dẫn trước khi đến, số thứ tự và trạng thái gọi sau check-in, cùng trang cá nhân xem kết luận, xét nghiệm và lịch tái khám. Đây là các đề xuất cho những lần triển khai sau.
