CREATE VIEW mart.outpatient_case_daily AS
WITH transfers AS (
    SELECT DISTINCT i.parent_encounter_id
    FROM dw.fact_encounter i
    JOIN dw.fact_encounter o ON o.encounter_id=i.parent_encounter_id
    WHERE i.encounter_type='INPATIENT' AND i.is_admission_eligible
      AND o.encounter_type='OUTPATIENT' AND i.admitted_at>=o.consultation_completed_at
), visits AS (
    SELECT d.calendar_date AS report_date, f.department_sk, f.encounter_id,
           CASE WHEN p.date_of_birth<=d.calendar_date
                THEN extract(year FROM age(d.calendar_date::timestamp,p.date_of_birth::timestamp))::int
           END AS age_years,
           x.diagnosis_code,
           coalesce(c.diagnosis_name,x.diagnosis_name,'Chưa ghi chẩn đoán chính') AS diagnosis_name,
           t.parent_encounter_id IS NOT NULL AS transferred
    FROM dw.fact_encounter f
    JOIN dw.dim_date d ON d.date_key=f.consultation_date_key
    JOIN dw.dim_patient p USING (patient_sk)
    LEFT JOIN dw.bridge_encounter_diagnosis b ON b.encounter_id=f.encounter_id AND b.is_primary AND b.is_active
    LEFT JOIN dw.dim_diagnosis x ON x.diagnosis_sk=b.diagnosis_sk AND x.diagnosis_id IS NOT NULL
    LEFT JOIN mart.diagnosis_catalog c USING (diagnosis_code)
    LEFT JOIN transfers t ON t.parent_encounter_id=f.encounter_id
    WHERE f.encounter_type='OUTPATIENT' AND f.status='COMPLETED' AND f.is_visit_eligible
      AND f.consultation_completed_at IS NOT NULL AND d.calendar_date IS NOT NULL
), age_bands AS (
    SELECT report_date, department_sk, diagnosis_code, diagnosis_name, transferred,
           CASE WHEN age_years<=12 THEN 1 WHEN age_years<=17 THEN 2
                WHEN age_years<=39 THEN 3 WHEN age_years<=59 THEN 4
                WHEN age_years>=60 THEN 5 ELSE 6 END AS age_group_order
    FROM visits
)
SELECT report_date, department_sk, diagnosis_code, diagnosis_name, a.age_group_order, labels.age_group,
       count(*) AS visit_count, count(*) FILTER (WHERE transferred) AS transfer_count
FROM age_bands a JOIN (VALUES (1,'0–12 tuổi'), (2,'13–17 tuổi'), (3,'18–39 tuổi'),
    (4,'40–59 tuổi'), (5,'Từ 60 tuổi'), (6,'Chưa rõ tuổi')) labels(age_group_order, age_group) USING (age_group_order)
GROUP BY report_date, department_sk, diagnosis_code, diagnosis_name, a.age_group_order, labels.age_group;

CREATE VIEW mart.lab_test_by_department_daily AS
SELECT d.calendar_date AS report_date, f.department_sk, t.test_code, t.test_name,
       count(*) AS order_count, count(*) FILTER (WHERE f.is_completed_eligible) AS completed_count,
       count(f.tat_minutes) AS tat_count, sum(f.tat_minutes) AS tat_minutes_sum,
       count(f.collected_at) FILTER (WHERE f.is_tat_eligible) AS collection_count,
       sum(extract(epoch FROM f.collected_at-f.ordered_at)/60.0)
           FILTER (WHERE f.is_tat_eligible) AS collection_minutes_sum,
       count(*) FILTER (WHERE f.is_tat_eligible AND f.collected_at IS NOT NULL AND f.processing_started_at IS NOT NULL)
           AS processing_wait_count,
       sum(extract(epoch FROM f.processing_started_at-f.collected_at)/60.0)
           FILTER (WHERE f.is_tat_eligible) AS processing_wait_minutes_sum,
       count(f.processing_started_at) FILTER (WHERE f.is_tat_eligible) AS processing_count,
       sum(extract(epoch FROM f.result_completed_at-f.processing_started_at)/60.0)
           FILTER (WHERE f.is_tat_eligible) AS processing_minutes_sum
FROM dw.fact_lab_order f
JOIN dw.dim_date d ON d.date_key=f.ordered_date_key
JOIN dw.dim_lab_test_type t USING (lab_test_type_sk)
WHERE d.calendar_date IS NOT NULL
GROUP BY d.calendar_date, f.department_sk, t.test_code, t.test_name;
