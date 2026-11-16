CREATE TABLE dw.demo_diagnosis_names (
    diagnosis_code TEXT PRIMARY KEY,
    diagnosis_name TEXT NOT NULL
);

CREATE TABLE dw.demo_diagnosis_comparison_daily (
    report_date DATE NOT NULL,
    department_sk BIGINT NOT NULL REFERENCES dw.dim_department,
    diagnosis_sk BIGINT NOT NULL REFERENCES dw.dim_diagnosis,
    dataset_sha256 TEXT NOT NULL,
    comparable_count BIGINT NOT NULL CHECK (comparable_count>0),
    matching_count BIGINT NOT NULL CHECK (matching_count BETWEEN 0 AND comparable_count),
    PRIMARY KEY (report_date, department_sk, diagnosis_sk)
);

CREATE OR REPLACE VIEW mart.diagnosis_catalog AS
SELECT d.diagnosis_code, coalesce(n.diagnosis_name,d.diagnosis_name) AS diagnosis_name
FROM dw.dim_diagnosis d
LEFT JOIN dw.demo_diagnosis_names n ON n.diagnosis_code=d.diagnosis_code
 AND d.diagnosis_name='Synthetic diagnosis '||substring(d.diagnosis_code FROM '^SYN-DX-([0-9]{3})$')
WHERE d.diagnosis_id IS NOT NULL AND d.is_active;

CREATE VIEW mart.diagnosis_comparison_by_source_daily AS
SELECT r.report_date, r.department_sk, r.diagnosis_code, coalesce(c.diagnosis_name,r.diagnosis_name) AS diagnosis_name,
       r.confirmed_count, r.comparable_count, r.matching_count, 'Cặp mã đã ghi'::text AS comparison_source
FROM mart.diagnosis_comparison_daily r LEFT JOIN mart.diagnosis_catalog c USING (diagnosis_code)
UNION ALL
SELECT s.report_date, s.department_sk, c.diagnosis_code, c.diagnosis_name,
       s.comparable_count, s.comparable_count, s.matching_count, 'Mô phỏng bổ sung'::text
FROM dw.demo_diagnosis_comparison_daily s
JOIN dw.dim_diagnosis d USING (diagnosis_sk)
JOIN mart.diagnosis_catalog c USING (diagnosis_code);
