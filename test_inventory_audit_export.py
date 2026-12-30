import unittest
from io import BytesIO

from openpyxl import load_workbook

from app import create_app


class InventoryAuditExportTestCase(unittest.TestCase):
    def setUp(self):
        self.app = create_app()
        self.app.config['TESTING'] = True
        self.client = self.app.test_client()

        with self.client.session_transaction() as session:
            session['user'] = {
                'id': 1,
                'username': 'admin',
                'is_admin': True,
                'workplaces': ['2동 신관 2층'],
            }
            session['workplace'] = '2동 신관 2층'

    def test_inventory_audit_export_returns_excel_workbook(self):
        response = self.client.get(
            '/integrated-management/inventory-audit/export'
            '?inventory_type=all'
            '&inventory_wp=2%EB%8F%99+%EC%8B%A0%EA%B4%80+2%EC%B8%B5'
            '&inventory_search_field=all'
            '&inventory_category='
            '&inventory_product_id='
            '&inventory_q='
        )

        self.assertEqual(response.status_code, 200)
        self.assertIn('attachment;', response.headers.get('Content-Disposition', ''))
        self.assertIn('inventory_audit_', response.headers.get('Content-Disposition', ''))
        self.assertIn('.xlsx', response.headers['Content-Disposition'])
        workbook = load_workbook(BytesIO(response.data), read_only=True)
        try:
            sheet = workbook['재고조사']
            headers = next(sheet.iter_rows(min_row=4, max_row=4, values_only=True))
            self.assertEqual(headers[:4], ('작업장', '카테고리', '코드', '품명'))
            self.assertEqual(headers[6:9], ('작업장 재고', '총재고', '실재고(작업장)'))
        finally:
            workbook.close()


if __name__ == '__main__':
    unittest.main()
