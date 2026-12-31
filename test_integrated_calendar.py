import sqlite3
import unittest
from datetime import date

from blueprints.admin import _integrated_month
from blueprints.production import _schedule_statistics, _load_schedule_stats_products


class IntegratedCalendarTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(':memory:')
        self.db.row_factory = sqlite3.Row
        self.addCleanup(self.db.close)
        self.db.executescript("""
            CREATE TABLE products (id INTEGER PRIMARY KEY, name, code, category, set_item_type, workplace);
            CREATE TABLE productions (id INTEGER PRIMARY KEY, production_date, product_id, workplace,
                planned_boxes, actual_boxes, status, note, set_schedule_item_id, schedule_id);
            CREATE TABLE production_schedules (id INTEGER PRIMARY KEY, scheduled_date, product_id, workplace,
                planned_boxes, status, line, note, set_schedule_item_id, schedule_source, production_id);
            CREATE TABLE work_days (date, type, overtime_hours, note);
            CREATE TABLE schedule_special_notes (id, workplace, note_date, title, content);
            INSERT INTO products VALUES
                (1,'김밥김','P1','김밥','','공장 A'),
                (2,'도시락','P2','세트','semi','공장 B'),
                (3,'낱캔','P3','세트','semi','공장 B'),
                (4,'명절 세트','P4','세트','finished','공장 B');
            INSERT INTO productions VALUES
                (11,'2024-02-09',1,'공장 A',12,10,'완료','',NULL,1),
                (12,'2024-02-09',2,'공장 B',300,250,'진행중','',NULL,2),
                (13,'2024-02-29',3,'공장 B',50,55,'완료','',NULL,NULL),
                (14,'2024-03-01',1,'공장 A',10,11,'완료','',NULL,NULL);
            INSERT INTO production_schedules VALUES
                (1,'2024-02-09',1,'공장 A',12,'예정','2','',NULL,'manual',11),
                (2,'2024-02-09',2,'공장 B',300,'예정','4','',NULL,'manual',NULL),
                (3,'2024-02-29',4,'',15,'예정','1','',NULL,'set_assembly',NULL);
            INSERT INTO work_days VALUES ('2024-02-29','overtime',1.5,'연장');
            INSERT INTO schedule_special_notes VALUES (1,'공장 B','2024-02-29','지원','오전');
        """)

    def month(self, token):
        return _integrated_month(self.db.cursor(), token, date(2024, 2, 1))

    def test_linked_and_direct_records_are_counted_once(self):
        data = self.month('2024-02')
        rows = data['events']
        self.assertEqual(len(rows), 4)
        self.assertEqual({row['id'] for row in rows}, {11, 12, 13, None})
        self.assertEqual([row['source'] for row in rows if row['id'] == 13], ['direct'])
        self.assertIn('공장 B', data['workplaces'])
        self.assertEqual(data['notes'][0]['title'], '지원')

    def test_plan_and_completed_output_by_unit(self):
        items = {e['unit']: e for e in self.month('2024-02')['events']}
        self.assertEqual(items['박스']['plan'], 12)
        self.assertEqual(items['박스']['actual'], 10)
        self.assertEqual(items['봉']['status'], '진행중')
        self.assertEqual(items['봉']['plan'], 300)
        self.assertEqual(items['봉']['actual'], 0)
        self.assertEqual(items['캔']['actual'], 55)
        self.assertEqual(items['세트']['workplace'], '공장 B')
        self.assertEqual(items['세트']['actual'], 0)

    def test_leap_day_and_empty_year_boundary(self):
        data = self.month('bad-month')
        self.assertEqual(data['month'], '2024-02')
        self.assertEqual(data['days'][32], 29)
        self.assertEqual(data['work']['2024-02-29']['label'], '잔업(1.5h)')
        december = self.month('2024-12')
        self.assertEqual(december['next'], '2025-01')
        self.assertEqual(december['events'], [])
        self.assertEqual(december['notes'], [])

    def statistics(self, user):
        self.db.executescript("""
            CREATE TABLE raw_materials (id, name, code, receiving_date, ja_ho, car_number);
            CREATE TABLE materials (id, name, code, unit, category);
            CREATE TABLE production_material_usage (production_id, material_id, raw_material_id,
                raw_material_name, raw_material_code_snapshot, override_receiving_date,
                override_car_number, expected_quantity, actual_quantity, component_product_id);
            INSERT INTO production_material_usage VALUES
                (11,NULL,NULL,'재래김','A01','2024-02-01','L1',3,5,NULL),
                (11,NULL,NULL,'재래김','A01','2024-02-02','L1',4,6,NULL),
                (11,NULL,NULL,'반제품',NULL,NULL,NULL,10,10,2),
                (12,NULL,NULL,'김',NULL,NULL,NULL,7,10,NULL),
                (13,NULL,NULL,'김',NULL,NULL,NULL,8,11,NULL);
        """)
        return _schedule_statistics(self.db.cursor(), ('2024-02-01','2024-02-29'), '공장 A', user)

    def test_statistics_limits_workplaces_and_keeps_registered_lots(self):
        stats = self.statistics({'workplaces':['공장 A']})
        self.assertEqual(list(stats['comparison']), ['공장 A'])
        self.assertEqual([r['id'] for r in stats['rows']], [11])
        self.assertEqual(stats['comparison']['공장 A']['박스']['actual'], 10)
        self.assertEqual(sum(r['used'] for r in stats['usage']), 11)
        self.assertEqual({r['received'] for r in stats['usage']}, {'2024-02-01','2024-02-02'})

    def test_statistics_only_shares_aggregates_for_other_sites(self):
        self.db.execute('UPDATE productions SET actual_boxes = 0 WHERE id = 11')
        stats = self.statistics({'is_admin':True})
        self.assertEqual(stats['comparison']['공장 A']['박스']['actual'], 0)
        self.assertEqual(stats['comparison']['공장 B']['캔']['actual'], 55)
        self.assertEqual(stats['comparison']['공장 B']['봉']['done'], 0)
        self.assertEqual([r['id'] for r in stats['rows']], [11])
        self.assertEqual({r['id'] for r in stats['usage']}, {11})

    def test_incomplete_status_excludes_actual_and_usage(self):
        self.db.execute("UPDATE productions SET status='미완료' WHERE id=11")
        stats = self.statistics({})
        self.assertEqual(stats['usage'], [])
        self.assertEqual(stats['comparison']['공장 A']['박스'], dict(plan=12, actual=0, count=1, done=0))

    def test_history_picker_uses_schedule_dates_and_only_completed_products(self):
        self.db.execute("UPDATE productions SET production_date='2024-03-11' WHERE id=11")
        products = _load_schedule_stats_products(self.db.cursor(), '공장 A')
        self.assertEqual([(p['code'], p['latest_production_date']) for p in products],
                         [('P1', '2024-03-01')])
        other = _load_schedule_stats_products(self.db.cursor(), '공장 B')
        self.assertEqual([p['code'] for p in other], ['P3'])
