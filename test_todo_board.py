import sqlite3
import unittest
from contextlib import contextmanager
from unittest.mock import patch

from flask import Flask, session

import core
from blueprints import main
from todo_markup import prepare_todo_detail


class TodoBoardTests(unittest.TestCase):
    def setUp(self):
        self.app = Flask(__name__)
        self.app.secret_key = 'todo-test'
        self.db = sqlite3.connect(':memory:')
        self.addCleanup(self.db.close)
        self.db.row_factory = sqlite3.Row
        with patch.object(core, '_dashboard_todo_schema_checked', False):
            core._ensure_dashboard_todo_schema(self.db)

    @contextmanager
    def transaction(self, mode):
        with self.db:
            yield self.db

    def post(self, action, item=None, user='writer', admin=False, **fields):
        with self.app.test_request_context('/dashboard/todos', method='POST', data=fields,
                                           headers={'Accept':'application/json'}), \
                patch.object(main, 'db_transaction', self.transaction), \
                patch.object(main, 'get_workplace', return_value='A'):
            session['user'] = dict(username=user, is_admin=admin)
            return self.app.make_response(main._write_todo(action,item))

    def item(self):
        return self.db.execute('SELECT * FROM dashboard_todos').fetchone()

    def test_markup_and_text(self):
        plain = '메모 <b>원문</b>\n다음 줄'
        self.assertEqual(prepare_todo_detail(plain, False),(plain,None))
        text, html = prepare_todo_detail('<strong style="color:red">작업</strong><br>확인',True)
        self.assertEqual(text,'작업\n확인')
        self.assertEqual(html,'<strong>작업</strong><br>확인')
        self.assertEqual(prepare_todo_detail(html,True),(text,html))

    def test_invalid_markup_does_not_save(self):
        for detail in ['<script>bad</script>', '<b>미완성', '<a href="javascript:void(0)">x</a>']:
            self.assertEqual(self.post('create',title='check',detail=detail,detail_format='html').status_code,409)
        self.assertIsNone(self.item())

    def test_edit_complete_restore_and_delete(self):
        item = self.post('create',title='one',detail='<b>업무</b>',detail_format='html').json['id']
        self.assertEqual(self.item()['detail'],'업무')
        self.assertEqual(self.item()['detail_html'],'<b>업무</b>')
        self.assertTrue(self.post('edit',item,title='two',revision=0).json['ok'])
        self.assertEqual(self.post('edit',item,title='old',revision=0).status_code,409)
        self.assertEqual(self.item()['title'],'two')
        self.post('toggle',item,todo_status='completed')
        self.assertIsNotNone(self.item()['done_at'])
        self.post('toggle',item,todo_status='info_needed')
        self.assertIsNone(self.item()['done_at'])
        self.assertEqual(self.item()['is_done'],0)
        self.post('delete',item)
        self.assertIsNone(self.item())

    def test_visibility_and_permissions(self):
        self.assertEqual(self.post('create',title='all',is_announcement=1).status_code,409)
        item = self.post('create',title='mine',is_private=1).json['id']
        for action in ['edit','toggle','delete']:
            self.assertEqual(self.post(action,item,user='other',admin=True,title='other').status_code,409)
        self.assertEqual(self.item()['title'],'mine')

    def test_editor_round_trip_and_search_text(self):
        source = ('<p style="text-align: center;"><span style="font-family: Batang; '
                  'font-size: 18pt; color: rgb(54, 203, 170);"><strong>출고</strong></span></p>'
                  '<table><tbody><tr><th><p>품명</p></th><td><p>김밥김</p></td></tr></tbody></table>')
        self.post('create',title='확인',detail_format='html',detail=source)
        row = self.item()
        self.assertIn('김밥김',row['detail'])
        self.assertNotIn('<',row['detail'])
        self.assertIn('color: #36cbaa',row['detail_html'])
        self.assertIn('<th><p>품명</p></th>',row['detail_html'])
        self.assertIn('font-size: 18pt',row['detail_html'])
        self.assertIn('text-align: center',row['detail_html'])
        self.assertEqual(prepare_todo_detail(row['detail_html'],True),(row['detail'],row['detail_html']))

    def test_editor_drops_unrelated_styles_and_attributes(self):
        _, html = prepare_todo_detail('<span onclick="test()" style="position:fixed;color:#123456;background:url(test)">본문</span>',True)
        self.assertEqual(html,'<span style="color: #123456">본문</span>')
