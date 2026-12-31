import sqlite3
import unittest
from unittest.mock import patch

from flask import Flask
from jinja2 import ChoiceLoader, DictLoader

from blueprints import printouts


class JournalTests(unittest.TestCase):
    def setUp(self):
        app = Flask(__name__)
        app.config.update(TESTING=True, SECRET_KEY='test')
        app.register_blueprint(printouts.bp)
        app.add_url_rule('/production/<int:production_id>', endpoint='production.production_detail')
        app.jinja_loader = ChoiceLoader([
            DictLoader({'base.html': '{% block content %}{% endblock %}'}),
            app.jinja_loader,
        ])
        self.client = app.test_client()
        self.workplace = '2동 신관 2층'
        with self.client.session_transaction() as session:
            session['user'] = {'username': 'journal', 'workplaces': [self.workplace]}
            session['workplace'] = self.workplace
        db = sqlite3.connect(':memory:')
        db.row_factory = sqlite3.Row
        self.db = db
        self.addCleanup(db.close)
        mock = patch.object(printouts, 'get_db', return_value=db)
        mock.start()
        self.addCleanup(mock.stop)

    def test_production_range_search_zero_and_workplace(self):
        self.db.executescript("""
            CREATE TABLE products (id, name, code);
            INSERT INTO products VALUES (1, '테스트 김', 'ABC');
            CREATE TABLE productions (id, production_date, product_id, status, workplace, planned_boxes, actual_boxes);
            INSERT INTO productions VALUES
                (1, '2026-11-30', 1, '완료', '2동 신관 2층', 30, 11),
                (2, '2026-12-01', 1, '완료', '2동 신관 2층', 50, 0),
                (3, '2026-12-01', 1, '미완료', '2동 신관 2층', 50, 20),
                (4, '2026-12-01', 1, '완료', '2동 신관 1층', 50, 10),
                (5, '2026-12-02', 1, '완료', '2동 신관 2층', 50, 100);
        """)
        page = self.client.get('/journals?date_from=2026-12-01&date_to=2026-11-30&production_q=abc').get_data(as_text=True)
        self.assertIn('PROD-1', page)
        self.assertIn('PROD-2', page)
        for other in (3, 4, 5):
            self.assertNotIn(f'PROD-{other}', page)
        self.assertIn('11 박스', page)
        self.assertIn('/production/2/print?autoprint=1', page)

    def test_empty_day_does_not_return_latest_month(self):
        with patch.object(printouts, '_journal_productions', return_value=[
                {'production_date': '2026-11-30', 'id': 8, 'actual_boxes': 90}]):
            page = self.client.get('/journals?production_date=2026-12-01').get_data(as_text=True)
        self.assertIn('내역이 없습니다', page)
        self.assertNotIn('PROD-8', page)

    def test_raw_lot_grouping_and_receipt_filter(self):
        self.db.executescript("""
            CREATE TABLE raw_materials (id, workplace, name, code, receiving_date, ja_ho,
                                        car_number, current_stock, used_quantity);
            INSERT INTO raw_materials VALUES
                (1,'2동 신관 2층','김','A','2026-12-01','LOT1','',2,3),
                (2,'2동 신관 2층','김','A','2026-12-01','LOT1','',4,3),
                (3,'2동 신관 2층','김','A','2026-12-02','LOT2','',10,0);
        """)
        page = self.client.get('/journals?tab=raw&raw_date=2026-12-01').get_data(as_text=True)
        self.assertIn('LOT1', page)
        self.assertNotIn('LOT2', page)
        self.assertIn('6 속', page)
        self.assertEqual(page.count('class="j-actions"'), 1)

    def test_scoped_print_data_and_sheet_link(self):
        items = [{'name': '소금', 'unit': 'kg', 'received_today': 10, 'outgoing_today': 2.5,
                  'opening_stock': 3, 'closing_stock': 10.5}]
        with patch.object(printouts, '_journal_material_dates', return_value=['2026-01-12']),                 patch.object(printouts, '_material_checksheet_rows', return_value=items) as load:
            page = self.client.get('/journals?tab=material&material_scope=sinan').get_data(as_text=True)
        self.assertEqual(load.call_args.args[1:], (self.workplace, '2026-01-12', 0, 'sinan'))
        self.assertIn('scope=sinan', page)
        self.assertIn('2.5 kg', page)
        self.assertIn('잔량 10.5 kg', page)

    def test_packaging_keeps_units_separate(self):
        entries = [{'unit': 'ea', 'quantity': 10}, {'unit': 'EA', 'quantity': 1},
                   {'unit': '롤', 'quantity': 2.1}, {'unit': 'box', 'quantity': 4}]
        self.assertEqual(printouts._journal_totals(entries, 'quantity'), {'EA': 11, '롤': 2.1, 'BOX': 4})

    def test_shared_material_export_is_available_in_correct_scope(self):
        self.db.executescript("""
            CREATE TABLE materials (id, code, category, workplace);
            CREATE TABLE productions (id, production_date, status, workplace);
            CREATE TABLE production_material_usage (production_id, material_id);
            CREATE TABLE material_lot_logs (material_id, material_lot_id, action, note, created_at);
            CREATE TABLE material_lots (id, receiving_date);
            INSERT INTO material_lot_logs VALUES
                (1, 5, 'export_request_complete', '2동 신관 2층 반출 완료', '2026-05-28 11:00:00'),
                (1, 6, 'export_request_complete', '2동 신관 1층 반출 완료', '2026-05-29 11:00:00');
        """)
        self.db.execute("INSERT INTO materials VALUES (1,'O5_S','기름',?)", (printouts.SHARED_WORKPLACE,))
        with patch.object(printouts, '_get_print_inventory_location_ids', return_value=[]):
            dates = printouts._journal_material_dates(self.db.cursor(), self.workplace, 'sinan')
            self.assertEqual(dates, ['2026-05-28'])
            self.assertEqual(printouts._journal_material_dates(self.db.cursor(), self.workplace, 'yemat'), [])
