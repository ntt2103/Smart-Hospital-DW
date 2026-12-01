"""Historical outpatient arrivals for the patient booking form."""

from datetime import date

from booking.errors import BookingError
from operations.foundation import connect


HISTORICAL_HOURS = """
WITH department_history AS MATERIALIZED (
    SELECT report_date, arrival_hour, arrival_count
    FROM mart.outpatient_arrivals_hourly
    JOIN mart.departments USING (department_sk)
    WHERE department_id = %(department_id)s
      AND report_date < LEAST(%(day)s::date, (CURRENT_TIMESTAMP AT TIME ZONE 'Asia/Ho_Chi_Minh')::date)
), bounds AS (
    SELECT greatest(min(report_date), max(report_date) - 27) AS start_date,
           max(report_date) AS end_date
    FROM department_history
), matching_dates AS (
    SELECT bounds.start_date + offsets.day_offset AS report_date
    FROM bounds
    CROSS JOIN LATERAL generate_series(0, bounds.end_date - bounds.start_date) AS offsets(day_offset)
    WHERE extract(isodow FROM bounds.start_date + offsets.day_offset) = extract(isodow FROM %(day)s::date)
), sample AS (
    SELECT count(*) AS matching_days FROM matching_dates
), hourly AS (
    SELECT arrival_hour, sum(arrival_count) AS arrivals, count(DISTINCT report_date) AS observed_days
    FROM department_history
    JOIN matching_dates USING (report_date)
    GROUP BY arrival_hour
)
SELECT start_date, end_date, matching_days, arrival_hour,
       round(arrivals::numeric / nullif(matching_days, 0), 1) AS average, observed_days
FROM bounds CROSS JOIN sample LEFT JOIN hourly ON true
ORDER BY arrival_hour
"""


def historical_hours(department_id: int, day: str) -> dict:
    if type(department_id) is not int or not 0 < department_id <= 2**63 - 1:
        raise BookingError('Mã khoa không hợp lệ.')
    try:
        selected_day = date.fromisoformat(day)
    except (TypeError, ValueError):
        raise BookingError('Ngày khám phải có định dạng YYYY-MM-DD.') from None
    if selected_day.isoformat() != day:
        raise BookingError('Ngày khám phải có định dạng YYYY-MM-DD.')

    with connect('dwh', 'reporter') as conn:
        rows = conn.execute(HISTORICAL_HOURS, {'department_id': department_id, 'day': selected_day}).fetchall()
    start, end, matching_days, *_ = rows[0]
    return {
        'start': start.isoformat() if start else None,
        'end': end.isoformat() if end else None,
        'matching_days': matching_days,
        'hours': [
            {'hour': hour, 'average': float(average), 'observed_days': observed_days}
            for _, _, _, hour, average, observed_days in rows
            if hour is not None
        ],
    }
