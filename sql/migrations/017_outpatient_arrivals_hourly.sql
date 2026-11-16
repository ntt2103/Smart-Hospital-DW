CREATE VIEW mart.outpatient_arrivals_hourly AS
SELECT d.calendar_date AS report_date, f.department_sk,
       extract(hour FROM f.checked_in_at AT TIME ZONE 'Asia/Ho_Chi_Minh')::int AS arrival_hour,
       count(*) AS arrival_count
FROM dw.fact_encounter f
JOIN dw.dim_date d ON d.date_key=f.checked_in_date_key
WHERE f.encounter_type='OUTPATIENT' AND f.checked_in_at IS NOT NULL AND d.calendar_date IS NOT NULL
GROUP BY d.calendar_date, f.department_sk, arrival_hour;
