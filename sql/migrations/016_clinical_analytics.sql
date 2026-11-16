-- Fresh staging inherits source columns. Bring existing staging to the same shape.
ALTER TABLE stg.encounters ADD COLUMN IF NOT EXISTS preliminary_diagnosis_id BIGINT;
ALTER TABLE dw.fact_encounter ADD COLUMN preliminary_diagnosis_sk BIGINT REFERENCES dw.dim_diagnosis;

CREATE VIEW mart.diagnosis_catalog AS
SELECT diagnosis_code, diagnosis_name
FROM dw.dim_diagnosis
WHERE diagnosis_id IS NOT NULL AND is_active;

CREATE VIEW mart.diagnosis_comparison_daily AS
SELECT d.calendar_date AS report_date, f.department_sk,
       diagnosis.diagnosis_code, diagnosis.diagnosis_name,
       count(*) AS confirmed_count,
       count(f.preliminary_diagnosis_sk) AS comparable_count,
       count(*) FILTER (WHERE f.preliminary_diagnosis_sk=b.diagnosis_sk) AS matching_count
FROM dw.fact_encounter f
JOIN dw.dim_date d ON d.date_key=dw.local_date_key(f.consultation_completed_at)
JOIN dw.bridge_encounter_diagnosis b ON b.encounter_id=f.encounter_id
 AND b.is_primary AND b.is_active AND b.recorded_at>=f.consultation_completed_at
JOIN dw.dim_diagnosis diagnosis ON diagnosis.diagnosis_sk=b.diagnosis_sk AND diagnosis.diagnosis_id IS NOT NULL
WHERE f.encounter_type='OUTPATIENT' AND f.status='COMPLETED'
GROUP BY d.calendar_date, f.department_sk, diagnosis.diagnosis_code, diagnosis.diagnosis_name;

CREATE VIEW mart.outpatient_arrivals_daily AS
SELECT d.calendar_date AS report_date, f.department_sk, count(*) AS arrival_count
FROM dw.fact_encounter f
JOIN dw.dim_date d ON d.date_key=f.checked_in_date_key
WHERE f.encounter_type='OUTPATIENT' AND f.checked_in_at IS NOT NULL AND d.calendar_date IS NOT NULL
GROUP BY d.calendar_date, f.department_sk;
