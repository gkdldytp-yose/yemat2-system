import sqlite3
import unittest
from unittest.mock import patch

from flask import Flask, session
from blueprints import admin


class InventoryAuditTests(unittest.TestCase):
    def setUp(self):
        self.app = Flask(__name__)
        self.app.secret_key = 'audit-test'
        self.db = sqlite3.connect(':memory:')
        self.addCleanup(self.db.close)
        self.db.row_factory = sqlite3.Row
        self.db.executescript("""
            CREATE TABLE raw_materials (id INTEGER PRIMARY KEY, workplace, code, name, car_number,
                ja_ho, receiving_date, current_stock REAL, total_stock REAL);
            CREATE TABLE raw_material_logs (raw_material_id, type, quantity, note, created_by);
            CREATE TABLE audit_logs (action, entity, entity_id, data, username, name, workplace, ip, created_at);
            CREATE TABLE materials (id INTEGER PRIMARY KEY, workplace, category, code, name, unit, current_stock);
            CREATE TABLE inv_locations (id INTEGER PRIMARY KEY, name, workplace_code, loc_type);
            CREATE TABLE material_lots (id INTEGER PRIMARY KEY, material_id, lot, receiving_date, quantity,
                received_quantity, current_quantity, is_disposed DEFAULT 0, lot_seq, unit_price, supplier_lot);
            CREATE TABLE inv_material_lot_balances (id INTEGER PRIMARY KEY, location_id, material_lot_id, qty, updated_at);
            CREATE TABLE material_lot_logs (material_lot_id, material_id, action, quantity, note);
            INSERT INTO raw_materials VALUES
                (1,'A','R','김','','L1','2026-01-01',5,5),
                (2,'A','R','김','','L2','2026-01-02',8,10),
                (3,'A','R','김','','L3','2026-01-03','',10);
            INSERT INTO materials VALUES (5,'공통','박스','M','포장','개',30);
            INSERT INTO inv_locations VALUES (1,'A','A','WORKPLACE'),(2,'B','B','WORKPLACE');
            INSERT INTO material_lots VALUES (1,5,'LOT','2026-01-01',30,30,30,0,1,0,'');
            INSERT INTO inv_material_lot_balances VALUES (1,1,1,10,''),(2,2,1,20,'');
        """)
        self.raw = dict(inv_id=2, inv_type='raw_material', workplace='A', current_stock=8, actual_stock=0)
        self.material = dict(inv_id=5, inv_type='material', workplace='B', current_stock=20, actual_stock=12)

    def apply(self, rows):
        with self.app.test_request_context('/', method='POST', json={'rows':rows}), \
                patch.object(admin,'get_db',return_value=self.db), patch.object(admin,'close_db'):
            session['user'] = {'is_admin':True, 'username':'tester'}
            return self.app.make_response(admin.integrated_inventory_audit_apply())

    def test_scope_and_zero(self):
        rows = admin._query_inventory_audit_rows(self.db.cursor(), [])
        self.assertEqual(len(rows),4)
        self.assertEqual(self.apply([self.raw,self.material]).json['applied_count'],2)
        self.assertEqual([r[0] for r in self.db.execute('SELECT current_stock FROM raw_materials')],[5,0,''])
        self.assertEqual([r[0] for r in self.db.execute('SELECT qty FROM inv_material_lot_balances')],[10,12])
        self.assertEqual(self.db.execute('SELECT current_stock FROM materials').fetchone()[0],22)
        self.assertEqual(self.db.execute('SELECT count(*) FROM audit_logs').fetchone()[0],2)

    def test_invalid_batch_never_changes_stock(self):
        for second in [self.raw, dict(self.material,current_stock=19),dict(self.material,workplace='C'),
                       dict(self.material,actual_stock=-1),dict(self.material,actual_stock='NaN')]:
            self.assertEqual(self.apply([self.raw,second]).status_code,409)
        self.assertEqual(self.db.execute('SELECT current_stock FROM raw_materials WHERE id=2').fetchone()[0],8)
        self.assertFalse(self.db.in_transaction)

    def test_shared_material_increase_and_stale_repeat(self):
        entry = dict(self.material,actual_stock=22)
        self.assertEqual(self.apply([entry]).status_code,200)
        self.assertEqual(self.apply([entry]).status_code,409)
        self.assertEqual(admin._get_workplace_material_stock(self.db.cursor(),5,'B'),22)
        self.assertEqual(admin._get_workplace_material_stock(self.db.cursor(),5,'A'),10)
        self.assertEqual(self.db.execute('SELECT current_stock FROM materials').fetchone()[0],32)
