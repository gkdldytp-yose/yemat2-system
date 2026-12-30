import sqlite3
import unittest
from unittest.mock import patch

from flask import Flask, session

from blueprints.production import (
    _build_material_requirement_product_box_map,
    _hide_unused_removed_bom_usage,
    schedule_material_capacity_bom,
)


class ProductionRequirementsTestCase(unittest.TestCase):
    def test_capacity_bom_includes_only_active_variants_and_all_regular_materials(self):
        conn = sqlite3.connect(':memory:')
        self.addCleanup(conn.close)
        conn.row_factory = sqlite3.Row
        conn.executescript("""
            CREATE TABLE products (id, name, code, workplace, sok_per_box,
                selected_silica_material_id, selected_pouch_material_id);
            CREATE TABLE bom (id, product_id, material_id, raw_material_id, quantity_per_box);
            CREATE TABLE materials (id, name, code, category, unit);
            CREATE TABLE raw_materials (id, name, code, workplace, current_stock);
            CREATE TABLE inv_locations (id, name, workplace_code);
            INSERT INTO products VALUES (1, '상품', 'A', '2동 신관 2층', 0, 2, 3);
            INSERT INTO materials VALUES
                (1, '실리카 5g', 'S50', '실리카', 'BOX'),
                (2, '실리카 4g', 'S40', '실리카', 'BOX'),
                (3, '파우치 A', 'PA', '파우치', 'EA'),
                (4, '파우치 B', 'PB', '파우치', 'EA'),
                (5, '기름 A', 'OA', '기름', 'kg'),
                (6, '기름 B', 'OB', '기름', 'kg');
            INSERT INTO bom SELECT id, 1, id, NULL, 1 FROM materials;
        """)
        app = Flask(__name__)
        app.secret_key = 'test'
        with app.test_request_context('/schedules/material-capacity-bom?product_id=1'), \
                patch('blueprints.production.db_connection', return_value=conn):
            session['user'] = {'username': 'admin', 'is_admin': True, 'workplaces': ['2동 신관 2층']}
            session['workplace'] = '2동 신관 2층'
            for silica, pouch, expected in [(2, 3, ['S40', 'PA']), (1, 4, ['S50', 'PB'])]:
                conn.execute('UPDATE products SET selected_silica_material_id=?, selected_pouch_material_id=?',
                             (silica, pouch))
                items = schedule_material_capacity_bom().get_json()['items']
                self.assertCountEqual([item['code'] for item in items], expected + ['OA', 'OB'])

    def test_unfinished_schedules_are_summed_and_completed_schedules_are_excluded(self):
        schedules = [
            {'product_id': 140, 'planned_boxes': 350, 'status': '예정'},
            {'product_id': 140, 'planned_boxes': 350, 'status': '진행중'},
            {'product_id': 140, 'planned_boxes': 350, 'status': '예정'},
            {'product_id': 140, 'planned_boxes': 999, 'status': '완료'},
        ]

        self.assertEqual(_build_material_requirement_product_box_map(schedules), {140: 1050.0})

    def test_removed_bom_hides_unused_estimates_but_keeps_actual_history(self):
        rows = [
            {'id': 1, 'material_id': 10, 'actual_quantity': None},
            {'id': 2, 'material_id': 11, 'actual_quantity': 3},
            {'id': 3, 'material_id': 12, 'actual_quantity': 0},
            {'id': 4, 'raw_material_id': 7, 'actual_quantity': 5},
        ]
        result = _hide_unused_removed_bom_usage(rows, [1, 2])
        self.assertEqual([row['id'] for row in result], [2, 3, 4])


if __name__ == '__main__':
    unittest.main()
