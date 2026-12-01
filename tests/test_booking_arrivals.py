import json
import unittest
from datetime import date
from decimal import Decimal
from unittest.mock import patch

from booking.arrivals import historical_hours
from booking.errors import BookingError


class BookingArrivalsTests(unittest.TestCase):
    @patch('booking.arrivals.connect')
    def test_history_has_serializable_bounds_and_hourly_counts(self, connect):
        query = connect.return_value.__enter__.return_value.execute
        query.return_value.fetchall.return_value = [
            (date(2026, 10, 5), date(2026, 11, 1), 4, 8, Decimal('3.5'), 2),
        ]

        result = historical_hours(7, '2026-11-02')

        connect.assert_called_once_with('dwh', 'reporter')
        self.assertEqual(query.call_args.args[1], {'department_id': 7, 'day': date(2026, 11, 2)})
        self.assertEqual(json.loads(json.dumps(result)), {
            'start': '2026-10-05', 'end': '2026-11-01', 'matching_days': 4,
            'hours': [{'hour': 8, 'average': 3.5, 'observed_days': 2}],
        })

    @patch('booking.arrivals.connect')
    def test_no_department_history_returns_empty_bounds(self, connect):
        query = connect.return_value.__enter__.return_value.execute
        query.return_value.fetchall.return_value = [(None, None, 0, None, None, None)]

        self.assertEqual(historical_hours(7, '2026-11-02'), {
            'start': None, 'end': None, 'matching_days': 0, 'hours': [],
        })

    @patch('booking.arrivals.connect')
    def test_invalid_department_or_date_is_rejected_before_query(self, connect):
        for department, day in [(False, '2026-11-02'), (2**63, '2026-11-02'),
                                (7, '20261102'), (7, '2026-02-30')]:
            with self.subTest(department=department, day=day):
                with self.assertRaises(BookingError):
                    historical_hours(department, day)
        connect.assert_not_called()
