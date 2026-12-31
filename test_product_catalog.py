import sqlite3
import unittest
from unittest.mock import patch

from flask import Flask
from jinja2 import ChoiceLoader, DictLoader

from blueprints.products import bp


class ProductCatalogTest(unittest.TestCase):
    def setUp(self):
        app = Flask(__name__)
        app.config.update(SECRET_KEY="test", TESTING=True)
        app.register_blueprint(bp)
        app.jinja_loader = ChoiceLoader([
            DictLoader({"base.html": "{% block content %}{% endblock %}"}),
            app.jinja_loader,
        ])
        self.client = app.test_client()
        with self.client.session_transaction() as session:
            session["user"] = {"username": "tester", "role": "production",
                               "workplaces": ["2동 신관 2층"]}
            session["workplace"] = "2동 신관 2층"
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.row_factory = sqlite3.Row
        self.db.executescript("""
            CREATE TABLE products (id INTEGER PRIMARY KEY, name, code, description,
                box_quantity, category, workplace, sheets_per_pack, cuts_per_sheet,
                set_item_type, sok_per_box, expiry_months, selected_silica_material_id,
                selected_pouch_material_id);
            CREATE TABLE bom (id INTEGER PRIMARY KEY, product_id, raw_material_id INTEGER, material_id INTEGER);
            CREATE TABLE raw_materials (id INTEGER PRIMARY KEY);
            CREATE TABLE materials (id INTEGER, name, category);
        """)
        for name in ("db_connection", "db_transaction"):
            mock = patch("blueprints.products." + name, return_value=self.db)
            mock.start()
            self.addCleanup(mock.stop)

    def test_create_and_lookup_with_missing_raw_link(self):
        response = self.client.post("/products/add", data={
            "name": "김밥용", "category": "김밥", "sok_per_box": "1.2345",
            "expiry_months": "7", "cuts_per_sheet": "none",
        })
        self.assertEqual(response.status_code, 302)
        self.db.execute("INSERT INTO bom VALUES (1, 1, 34, NULL)")
        html = self.client.get("/products").get_data(as_text=True)
        self.assertIn('data-raw="1"', html)
        self.assertIn('data-sok="1.2345"', html)
        self.assertIn('data-expiry="7"', html)
        self.db.execute("INSERT INTO raw_materials VALUES (34)")
        html = self.client.get("/products").get_data(as_text=True)
        self.assertIn('data-raw="0"', html)

    def test_finished_set_ignores_pack_fields(self):
        self.client.post("/products/add", data={
            "name": "선물세트", "category": "세트", "set_item_type": "finished",
            "sok_per_box": "4", "box_quantity": "20",
        })
        row = self.db.execute("SELECT * FROM products").fetchone()
        self.assertEqual(row["sok_per_box"], 0)
        self.assertEqual(row["box_quantity"], 1)
        self.assertEqual(row["expiry_months"], 12)

    def prepare_bom(self):
        self.db.executescript("""
            ALTER TABLE bom ADD COLUMN component_product_id INTEGER;
            ALTER TABLE bom ADD COLUMN quantity_per_box;
            ALTER TABLE bom ADD COLUMN quantity_per_box_expr;
            ALTER TABLE bom ADD COLUMN sok_per_box;
            ALTER TABLE raw_materials ADD COLUMN code;
            ALTER TABLE materials ADD COLUMN workplace;
            ALTER TABLE materials ADD COLUMN unit;
            INSERT INTO products (id, workplace, sok_per_box, set_item_type)
            VALUES (1, '2동 신관 2층', 2.5, ''), (2, '2동 신관 2층', 0, 'semi');
            INSERT INTO materials VALUES
                (1, '포장 A', '파우치', NULL, 'EA'),
                (2, '포장 B', '파우치', NULL, 'EA');
            INSERT INTO raw_materials VALUES (4, 'A01'), (5, 'A01');
        """)
        return {
            'item_type': 'batch', 'raw_id': '4',
            'mat_ids[]': ['1', '2'], 'mat_quantities[]': ['1/3', '1'],
            'mat_edits[]': ['', ''], 'component_ids[]': ['2'],
            'component_quantities[]': ['2'], 'component_edits[]': [''],
        }

    def test_bom_batch_and_variant_deletion(self):
        data = self.prepare_bom()
        url = '/products/1/bom/add-individual'
        self.assertEqual(self.client.post(url, data=data).get_json(), {'saved': 4})
        rows = self.db.execute('SELECT * FROM bom ORDER BY id').fetchall()
        self.assertEqual(rows[0]['sok_per_box'], 2.5)
        self.assertEqual(rows[1]['quantity_per_box_expr'], '1/3')
        self.assertEqual(rows[3]['component_product_id'], 2)
        self.assertEqual(self.client.post(url, data={'item_type': 'batch', 'raw_id': '5'}).status_code, 400)
        self.client.post(f"/bom/{rows[1]['id']}/delete")
        self.assertEqual(self.db.execute('SELECT selected_pouch_material_id FROM products WHERE id=1').fetchone()[0], 2)

    def test_bom_batch_rolls_back_invalid_quantity(self):
        data = self.prepare_bom()
        data['component_quantities[]'] = ['1/0']
        result = self.client.post('/products/1/bom/add-individual', data=data)
        self.assertEqual(result.status_code, 400)
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM bom').fetchone()[0], 0)
