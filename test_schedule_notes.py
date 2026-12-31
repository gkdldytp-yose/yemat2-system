import sqlite3
import unittest
from contextlib import contextmanager
from unittest.mock import patch

from flask import Flask, session

from blueprints import production


class ScheduleNotesTest(unittest.TestCase):
    def setUp(self):
        self.app = Flask(__name__)
        self.app.secret_key = 'notes-test'
        self.db = sqlite3.connect(':memory:')
        self.db.row_factory = sqlite3.Row
        self.addCleanup(self.db.close)
        self.db.execute("""
            CREATE TABLE schedule_special_notes (
                id INTEGER PRIMARY KEY, workplace, note_date, note_color, title, content,
                created_by, updated_by, created_at DEFAULT CURRENT_TIMESTAMP, updated_at DEFAULT CURRENT_TIMESTAMP)
        """)
        self.payload = dict(title='점검',note_color='violet',dates=['2026-12-31','2027-01-01','2026-12-31'])

    @contextmanager
    def transaction(self, mode):
        with self.db:
            yield self.db

    def post(self, payload, delete=None, workplace='A', allowed=True):
        with self.app.test_request_context('/',method='POST',json=payload), \
                patch.object(production,'db_transaction',self.transaction), \
                patch.object(production,'get_workplace',return_value=workplace), \
                patch.object(production,'_has_schedule_admin_permission',return_value=allowed), \
                patch.object(production,'audit_log'):
            session['user'] = dict(username='tester',is_admin=True)
            result = production.delete_schedule_special_note(delete) if delete else production.save_schedule_special_note()
            return self.app.make_response(result)

    def test_cross_month_and_independent_edits(self):
        saved = self.post(self.payload).json['notes']
        self.assertEqual([n['note_date'] for n in saved],['2026-12-31','2027-01-01'])
        first = saved[0]
        self.assertEqual(first['note_color'],'violet')
        change = dict(self.payload,note_id=first['id'],original=first,note_color='green',content='확인\n완료')
        self.assertEqual(self.post(change).status_code,400)
        change['dates'] = ['2026-12-30']
        new = self.post(change).json['notes'][0]
        self.assertEqual(new['content'],'확인\n완료')
        self.assertEqual(new['note_color'],'green')
        self.assertEqual(self.post(change).status_code,400)
        self.assertEqual(self.post(dict(original=first),first['id']).status_code,400)
        self.assertTrue(self.post(dict(original=new),first['id']).json['ok'])
        remaining = production._load_schedule_special_notes(self.db.cursor(),'A','2026-12-01','2027-01-31')
        self.assertEqual(remaining,saved[1:])

    def test_workplace_and_delete_permissions(self):
        key = self.post(self.payload).json['ids'][0]
        self.assertEqual(self.post({},key,workplace='B').status_code,400)
        self.assertEqual(self.post({},key,allowed=False).status_code,400)
        self.assertEqual(self.post(self.payload,allowed=False).status_code,400)
        self.assertEqual(self.db.execute('SELECT count(*) FROM schedule_special_notes').fetchone()[0],2)

    def test_validation_and_old_colors(self):
        for dates in [[],['2026-02-29'],['2026-01-01','invalid']]:
            self.assertEqual(self.post(dict(self.payload,dates=dates)).status_code,400)
        self.assertEqual(self.post(dict(self.payload,title='  ')).status_code,400)
        self.assertEqual(self.db.execute('SELECT count(*) FROM schedule_special_notes').fetchone()[0],0)
        self.assertEqual(production._normalize_schedule_special_note_color('red'),'rose')
