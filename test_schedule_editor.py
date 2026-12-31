import json
import sqlite3
import unittest
from contextlib import contextmanager
from unittest.mock import patch

from flask import Flask, session

from blueprints import production


class CalendarEditorTest(unittest.TestCase):
    def setUp(self):
        self.app = Flask(__name__)
        self.app.secret_key = 'calendar-test'
        self.db = sqlite3.connect(':memory:')
        self.db.row_factory = sqlite3.Row
        self.addCleanup(self.db.close)
        self.db.executescript("""
            CREATE TABLE production_schedules (
                id INTEGER PRIMARY KEY, product_id, scheduled_date, planned_boxes, note, status,
                line, line_usage_disabled, workplace, production_id, export_schedule_id,
                set_schedule_id, schedule_source DEFAULT 'manual');
            CREATE TABLE productions (
                id INTEGER PRIMARY KEY, product_id, production_date, planned_boxes, status,
                note, schedule_id, workplace, line_usage_disabled, export_schedule_id,
                set_schedule_id, actual_boxes, entry_mode, set_schedule_item_id);
            CREATE TABLE production_material_usage (id INTEGER PRIMARY KEY, raw_material_id, production_id, material_id, component_product_id,
                raw_material_name, expected_quantity, actual_quantity);
            CREATE TABLE products (id, name, set_item_type, selected_silica_material_id, selected_pouch_material_id);
            CREATE TABLE bom (id INTEGER PRIMARY KEY, product_id, material_id, component_product_id, quantity_per_box);
            CREATE TABLE materials (id, category);
            INSERT INTO bom VALUES (1, 4, 20, NULL, 0.25);
        """)
        self.payload = dict(product_id='4', scheduled_dates=['2026-12-01'], planned_boxes='150',
                            production_lines=['1', '3'], note='확인')
        for name in ['audit_log', '_link_manual_semi_schedule_to_set_schedule',
                     '_reconnect_export_schedule_for_replacement_production']:
            self.enterContext(patch.object(production, name, return_value=None))
        self.enterContext(patch.object(production, '_is_schedule_product_selectable', return_value=True))
        self.assertEqual(self.post().status_code, 200)

    @contextmanager
    def transaction(self, mode):
        self.assertEqual(mode, 'IMMEDIATE')
        with self.db:
            yield self.db

    def post(self, op='add', workplace='A', allowed=True, **changes):
        with self.app.test_request_context('/', method='POST', data=dict(self.payload, **changes),
                                           headers={'Accept': 'application/json'}), \
                patch.object(production, 'db_transaction', self.transaction), \
                patch.object(production, 'get_workplace', return_value=workplace), \
                patch.object(production, '_has_schedule_admin_permission', return_value=allowed):
            session['user'] = dict(username='tester', is_admin=True)
            if op == 'add':
                result = production.add_schedule()
            elif op == 'legacy':
                with patch.object(production, '_load_schedule_selectable_products', return_value=[]):
                    result = production.edit_production_plan(1)
            elif op == 'update':
                result = production.update_calendar_schedule(1)
            else:
                result = production.delete_schedule(1)
            return self.app.make_response(result)

    def test_completed_on_either_side_and_reverse_link(self):
        for table in ['productions', 'production_schedules']:
            self.db.execute('UPDATE production_schedules SET production_id=NULL')
            self.db.execute(f"UPDATE {table} SET status='완료'")
            self.db.commit()
            for op in ['update', 'delete']:
                response = self.post(op)
                self.assertEqual(response.status_code, 400)
                self.assertIn('완료', response.json['message'])
            self.db.execute(f"UPDATE {table} SET status='예정'")

    def test_changes_are_atomic(self):
        self.assertEqual(self.post('update', scheduled_dates=['2027-01-02'], planned_boxes='25',
                                   line_usage_disabled='1').status_code, 200)
        self.assertEqual(tuple(self.db.execute("""
            SELECT ps.scheduled_date, pr.production_date, ps.planned_boxes, pr.planned_boxes,
                   ps.line, ps.line_usage_disabled, pr.line_usage_disabled
            FROM production_schedules ps JOIN productions pr ON ps.production_id=pr.id
        """).fetchone()), ('2027-01-02', '2027-01-02', 25, 25, '', 1, 1))

    def test_bad_form_and_duplicate_dates(self):
        for change in [dict(planned_boxes='0'), dict(scheduled_dates=['2026-01-01', '2026-02-30']),
                       dict(production_lines=['13']), dict(scheduled_dates=[])]:
            self.assertEqual(self.post(**change).status_code, 400)
        self.assertEqual(self.post(scheduled_dates=['2027-01-01'] * 2).status_code, 200)
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM productions').fetchone()[0], 2)

    def test_permission_stale_and_linked(self):
        original = json.dumps(dict(self.db.execute('SELECT * FROM production_schedules').fetchone()))
        self.assertEqual(self.post('update', original=original, note='변경').status_code, 200)
        for op in ['update', 'delete']:
            self.assertEqual(self.post(op, allowed=False).status_code, 403)
            self.assertEqual(self.post(op, workplace='B').status_code, 400)
            self.assertEqual(self.post(op, original=original).status_code, 400)
        self.db.execute("UPDATE production_schedules SET schedule_source='export'")
        self.assertEqual(self.post('update', planned_boxes='44').status_code, 400)
        self.assertEqual(self.post('update', production_lines=['2']).status_code, 200)

    def test_detail_and_calendar_share_estimates_and_locks(self):
        self.assertEqual(self.post('legacy', production_date='2026-12-02', planned_boxes='100').status_code, 200)
        usage = 'SELECT expected_quantity FROM production_material_usage WHERE production_id=1'
        self.assertEqual(self.db.execute(usage).fetchone()[0], 25)
        self.assertEqual(self.post('update', planned_boxes='60').status_code, 200)
        self.assertEqual(self.db.execute(usage).fetchone()[0], 15)
        self.db.execute('UPDATE production_material_usage SET actual_quantity=8')
        self.db.commit()
        for op in ['legacy', 'update']:
            self.assertEqual(self.post(op, production_date='2026-12-03', scheduled_dates=['2026-12-03']).status_code, 400)
        self.db.execute("UPDATE production_schedules SET status='완료'")
        self.db.commit()
        self.assertEqual(self.post('legacy', production_date='2026-12-01').status_code, 400)
        self.assertEqual(self.db.execute('SELECT actual_quantity FROM production_material_usage').fetchone()[0], 8)
