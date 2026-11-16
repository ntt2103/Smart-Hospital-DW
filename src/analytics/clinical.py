"""Metabase questions for outpatient arrivals."""

ARRIVALS_DASHBOARD = 'Lượt đến khám theo thứ'
WEEKDAYS = ('Thứ Hai', 'Thứ Ba', 'Thứ Tư', 'Thứ Năm', 'Thứ Sáu', 'Thứ Bảy', 'Chủ nhật')

LAYOUTS = {
    ARRIVALS_DASHBOARD: [(0, 0, 24, 6), (6, 0, 16, 7), (6, 16, 8, 7),
                         (13, 0, 24, 6), (19, 0, 24, 6), (25, 0, 24, 4)],
}

DESCRIPTIONS = {
    ARRIVALS_DASHBOARD: ('Đếm lượt check-in ngoại trú theo ngày tại Việt Nam. Trung bình của mỗi thứ '
                        'tính trên số ngày thuộc thứ đó trong khoảng lọc, gồm cả ngày có 0 lượt. '
                        'Bộ lọc Thứ xem theo giờ áp dụng cho biểu đồ theo giờ và bảng giờ cao điểm.'),
}


def questions(report_filter):
    report_days = """generate_series(CAST({{start}} AS date)::timestamp,
                                    CAST({{end}} AS date)::timestamp, interval '1 day') AS days(day)"""
    weekday_values = ', '.join(f"({index},'{name}')" for index, name in enumerate(WEEKDAYS, 1))
    weekdays = f'weekdays(iso_day, weekday) AS (VALUES {weekday_values})'
    daily = f"""WITH arrivals AS (
      SELECT report_date, sum(arrival_count) AS arrival_count
      FROM mart.outpatient_arrivals_daily WHERE {report_filter} GROUP BY report_date
    ), daily AS (
      SELECT days.day::date AS report_date, coalesce(a.arrival_count, 0) AS arrival_count
      FROM {report_days}
      LEFT JOIN arrivals a ON a.report_date=days.day::date
    )"""
    weekday = f'{daily}, {weekdays}'
    weekday_group = """FROM weekdays w
      LEFT JOIN daily d ON extract(isodow FROM d.report_date)=w.iso_day
      GROUP BY w.iso_day, w.weekday ORDER BY w.iso_day"""
    hourly = f"""WITH {weekdays}, selected_days AS (
      SELECT days.day::date AS report_date FROM {report_days}
      JOIN weekdays w ON w.iso_day=extract(isodow FROM days.day)
      WHERE w.weekday={{{{weekday}}}}
    ), hourly_totals AS (
      SELECT arrival_hour, sum(arrival_count) AS total
      FROM mart.outpatient_arrivals_hourly JOIN selected_days USING (report_date)
      WHERE {report_filter} GROUP BY arrival_hour
    ), hourly AS (
      SELECT h.hour, lpad(h.hour::text,2,'0')||':00' AS hour_start,
             lpad(((h.hour+1)%24)::text,2,'0')||':00' AS hour_end,
             coalesce(t.total,0) AS total,
             round(coalesce(t.total,0)/d.day_count,1) AS per_day
      FROM generate_series(0,23) AS h(hour)
      LEFT JOIN hourly_totals t ON t.arrival_hour=h.hour
      CROSS JOIN (SELECT count(*) AS day_count FROM selected_days) d
      WHERE d.day_count>0
    )"""
    return {
        ARRIVALS_DASHBOARD: [
            ('Lượt đến khám trung bình theo thứ', weekday + ' SELECT w.weekday AS "Thứ", '
             'round(avg(d.arrival_count),1) AS "Trung bình lượt" ' + weekday_group, 'bar'),
            ('Lượt đến khám trung bình theo giờ', hourly + ' SELECT hour_start AS "Giờ bắt đầu", '
             'per_day AS "Trung bình lượt" FROM hourly ORDER BY hour', 'bar'),
            ('Ba khung giờ đông nhất', hourly + ''' SELECT hour_start||'–'||hour_end AS "Khung giờ",
             total AS "Tổng lượt", per_day AS "Trung bình lượt" FROM hourly
             WHERE total>0 ORDER BY total DESC, hour LIMIT 3''', 'table'),
            ('Lượt đến khám từng ngày', daily + ' SELECT report_date, arrival_count AS "Lượt đến khám" '
             'FROM daily ORDER BY report_date', 'line'),
            ('Tổng và khoảng dao động theo thứ', weekday + ''' SELECT w.weekday AS "Thứ",
             count(d.report_date) AS "Số ngày", coalesce(sum(d.arrival_count),0) AS "Tổng lượt",
             round(avg(d.arrival_count),1) AS "Trung bình", min(d.arrival_count) AS "Ít nhất",
             max(d.arrival_count) AS "Nhiều nhất" ''' + weekday_group, 'table'),
        ],
    }
