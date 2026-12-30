import unittest

from blueprints.production import _calendar_data


class ProductionCalendarTest(unittest.TestCase):
    def test_sunday_first_and_leap_day(self):
        days = _calendar_data(2024, 2, [], {'2024-02-29': {
            'type': 'overtime', 'overtime_hours': 1.5,
        }})['days']
        self.assertEqual(len(days), 35)
        self.assertEqual(days[:4], [None] * 4)
        self.assertEqual(days[32]['date'], '2024-02-29')
        self.assertEqual(days[32]['work']['text'], '잔업(1.5h)')
        self.assertEqual(days[-2:], [None, None])

    def test_separate_units_and_ignore_unfinished_output(self):
        rows = [
            dict(scheduled_date='2026-12-01', quantity_unit=unit, planned_boxes=plan,
                 actual_boxes=actual, is_completed=done)
            for unit, plan, actual, done in [
                ('박스', 100, 110, True), ('박스', 100, 40, False), ('봉', 500, 480, True)
            ]
        ]
        data = _calendar_data(2026, 12, rows, {})
        self.assertEqual(data['days'][2]['rows'], rows)
        self.assertEqual((data['count'], data['completed']), (3, 2))
        self.assertEqual(data['totals'], {'박스': [200, 110], '봉': [500, 480]})
        self.assertEqual(data['rate'], '55.0%')

    def test_empty_month_has_no_rate(self):
        data = _calendar_data(2026, 11, [], {})
        self.assertEqual(data['days'][0]['day'], 1)
        self.assertEqual(data['rate'], '–')
