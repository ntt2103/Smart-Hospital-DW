"""Metabase questions for outpatient diagnoses, admissions and laboratory orders."""

DISEASE_DASHBOARD = 'Bệnh thường gặp theo khoa và độ tuổi'
TRANSFER_DASHBOARD = 'Chuyển ngoại trú sang nội trú'
LAB_DASHBOARD = 'Xét nghiệm theo khoa và loại'
AGE_GROUPS = ('0–12 tuổi', '13–17 tuổi', '18–39 tuổi', '40–59 tuổi', 'Từ 60 tuổi', 'Chưa rõ tuổi')

LAYOUTS = {
    DISEASE_DASHBOARD: [(0, 0, 12, 4), (0, 12, 12, 4), (4, 0, 24, 7), (11, 0, 24, 8),
                        (19, 0, 12, 6), (19, 12, 12, 6)],
    TRANSFER_DASHBOARD: [(0, 0, 8, 4), (0, 8, 8, 4), (0, 16, 8, 4), (4, 0, 24, 7),
                         (11, 0, 24, 9), (20, 0, 24, 4)],
    LAB_DASHBOARD: [(0, 0, 8, 4), (0, 8, 8, 4), (0, 16, 8, 4), (4, 0, 24, 7),
                    (11, 0, 24, 9), (20, 0, 24, 4)],
}

DESCRIPTIONS = {
    DISEASE_DASHBOARD: ('Đếm lượt ngoại trú đã hoàn tất theo chẩn đoán chính. '
                        'Tuổi tính tại ngày bắt đầu khám theo giờ Việt Nam.'),
    TRANSFER_DASHBOARD: ('Đếm lượt ngoại trú đã hoàn tất có đợt nhập viện liên kết bằng lượt khám cha. '
                         'Nhập viện tính từ thời điểm hoàn tất khám trở đi. Lọc theo ngày và khoa ngoại trú.'),
    LAB_DASHBOARD: ('Đếm chỉ định theo ngày và khoa chỉ định. Thời gian tính bằng phút trên '
                    'xét nghiệm đã hoàn tất có đủ mốc thời gian cho từng công đoạn.'),
}


def questions(report_filter):
    case_filter = report_filter + ' [[AND age_group={{age_group}}]]'
    cases = f'FROM mart.outpatient_case_daily WHERE {case_filter}'
    diagnosed = f'{cases} AND diagnosis_code IS NOT NULL'
    labs = f'FROM mart.lab_test_by_department_daily WHERE {report_filter}'
    transfer_pct = 'round(100.0*sum(transfer_count)/nullif(sum(visit_count),0),2)'
    tat = 'round(sum(tat_minutes_sum)/nullif(sum(tat_count),0),1)'

    return {
        DISEASE_DASHBOARD: [
            ('Lượt có chẩn đoán chính', f'SELECT coalesce(sum(visit_count),0) AS value {diagnosed}', 'scalar'),
            ('Số mã bệnh đã ghi nhận', f'SELECT count(DISTINCT diagnosis_code) AS value {diagnosed}', 'scalar'),
            ('10 bệnh thường gặp trong phạm vi lọc', f'''SELECT diagnosis_name AS "Tên bệnh",
                sum(visit_count) AS "Lượt chẩn đoán" {diagnosed}
                GROUP BY diagnosis_code, diagnosis_name ORDER BY sum(visit_count) DESC, diagnosis_code LIMIT 10''', 'bar'),
            ('5 bệnh thường gặp theo từng khoa và nhóm tuổi', f'''WITH counts AS (
                SELECT department_sk, age_group_order, age_group, diagnosis_code, diagnosis_name,
                       sum(visit_count) AS visits {diagnosed} GROUP BY 1,2,3,4,5
              ), ranked AS (
                SELECT *, row_number() OVER (PARTITION BY department_sk, age_group_order
                    ORDER BY visits DESC, diagnosis_code) AS rank,
                    round(100.0*visits/sum(visits) OVER (PARTITION BY department_sk, age_group_order),2) AS share
                FROM counts
              ) SELECT d.department_id AS "Mã khoa", d.department_name AS "Khoa", age_group AS "Nhóm tuổi",
                    rank AS "Hạng", diagnosis_code AS "Mã bệnh", diagnosis_name AS "Tên bệnh",
                    visits AS "Lượt chẩn đoán", share AS "Tỷ trọng trong nhóm (%)"
                FROM ranked JOIN mart.departments d USING (department_sk)
                WHERE rank<=5 ORDER BY d.department_id, age_group_order, rank''', 'table'),
            ('Danh mục mã và tên bệnh', 'SELECT diagnosis_code AS "Mã bệnh", diagnosis_name AS "Tên bệnh" '
             'FROM mart.diagnosis_catalog ORDER BY diagnosis_code', 'table'),
        ],
        TRANSFER_DASHBOARD: [
            ('Lượt ngoại trú đã hoàn tất', f'SELECT coalesce(sum(visit_count),0) AS value {cases}', 'scalar'),
            ('Lượt chuyển sang nội trú', f'SELECT coalesce(sum(transfer_count),0) AS value {cases}', 'scalar'),
            ('Tỷ lệ chuyển nội trú (%)', f'SELECT {transfer_pct} AS value {cases} HAVING sum(visit_count)>0', 'scalar'),
            ('10 chẩn đoán có nhiều lượt chuyển nhất', f'''SELECT diagnosis_name AS "Chẩn đoán chính",
                sum(transfer_count) AS "Lượt chuyển" {diagnosed} GROUP BY diagnosis_code, diagnosis_name
                HAVING sum(transfer_count)>0 ORDER BY sum(transfer_count) DESC, diagnosis_code LIMIT 10''', 'bar'),
            ('Lượt chuyển theo khoa, bệnh và nhóm tuổi', f'''WITH cohorts AS (
                SELECT department_sk, age_group_order, age_group, diagnosis_code, diagnosis_name,
                    sum(visit_count) AS visits, sum(transfer_count) AS transfers, {transfer_pct} AS rate
                {cases} GROUP BY 1,2,3,4,5
              ) SELECT d.department_id AS "Mã khoa", d.department_name AS "Khoa ngoại trú", age_group AS "Nhóm tuổi",
                    diagnosis_code AS "Mã bệnh", diagnosis_name AS "Chẩn đoán chính", visits AS "Lượt ngoại trú",
                    transfers AS "Lượt chuyển", rate AS "Tỷ lệ chuyển (%)"
                FROM cohorts JOIN mart.departments d USING (department_sk) WHERE transfers>0
                ORDER BY transfers DESC, rate DESC, d.department_id, age_group_order, diagnosis_code''', 'table'),
        ],
        LAB_DASHBOARD: [
            ('Lượt chỉ định xét nghiệm', f'SELECT coalesce(sum(order_count),0) AS value {labs}', 'scalar'),
            ('Xét nghiệm đã hoàn tất', f'SELECT coalesce(sum(completed_count),0) AS value {labs}', 'scalar'),
            ('Thời gian trung bình từ chỉ định đến kết quả (phút)', f'SELECT {tat} AS value {labs} HAVING sum(tat_count)>0', 'scalar'),
            ('10 loại xét nghiệm được chỉ định nhiều nhất', f'''SELECT test_name AS "Xét nghiệm",
                sum(order_count) AS "Lượt chỉ định" {labs}
                GROUP BY test_code, test_name ORDER BY sum(order_count) DESC, test_code LIMIT 10''', 'bar'),
            ('Loại xét nghiệm và thời gian theo khoa', f'''WITH counts AS (
                SELECT department_sk, test_code, test_name, sum(order_count) AS orders,
                    sum(completed_count) AS completed, sum(tat_count) AS timed, {tat} AS tat,
                    round(sum(collection_minutes_sum)/nullif(sum(collection_count),0),1) AS collection,
                    round(sum(processing_wait_minutes_sum)/nullif(sum(processing_wait_count),0),1) AS processing_wait,
                    round(sum(processing_minutes_sum)/nullif(sum(processing_count),0),1) AS processing
                {labs} GROUP BY 1,2,3
              ) SELECT d.department_id AS "Mã khoa", d.department_name AS "Khoa chỉ định", test_code AS "Mã xét nghiệm",
                    test_name AS "Loại xét nghiệm", orders AS "Chỉ định", completed AS "Hoàn tất",
                    timed AS "Lượt có TAT", tat AS "TB chỉ định → kết quả (phút)",
                    collection AS "TB chờ lấy mẫu (phút)", processing_wait AS "TB chờ xử lý (phút)",
                    processing AS "TB xử lý → kết quả (phút)"
                FROM counts JOIN mart.departments d USING (department_sk)
                ORDER BY d.department_id, orders DESC, test_code''', 'table'),
        ],
    }
