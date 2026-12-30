"""Independent run records and the v13 journal migration."""

from contextlib import closing
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest

import run_store
import storage


OWNER = ('local', 'main')


class RunStoreTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / 'runs.db'

    def legacy(self):
        db = sqlite3.connect(self.path)
        with storage.transaction(db):
            for migration in storage.MIGRATIONS[:13]:
                migration(db)
            db.execute('PRAGMA user_version=13')
        return db

    def test_standalone_scope_and_execution_slots(self):
        with closing(storage.open_database(self.path)) as db, db:
            def start(uid, mode='foreground', **links):
                run_store.start(db, OWNER, uid, started=1, mode=mode, pid=2, limits={}, **links)

            start('one')
            start('two', 'background')
            start('child', parent_run_id='one')
            with self.assertRaises(sqlite3.IntegrityError):
                start('conflict')
            self.assertFalse(db.execute('SELECT 1 FROM tasks').fetchone())
            self.assertFalse(db.execute('SELECT 1 FROM task_runs').fetchone())
            with self.assertRaises(ValueError):
                start('invalid', resumed_from='one')
            for other in [('other', 'main'), ('local', 'other')]:
                self.assertIsNone(run_store.get(db, other, 'one'))
                with self.assertRaises(ValueError):
                    run_store.start(db, other, 'cross', started=1, mode='background', pid=2,
                                    limits={}, parent_run_id='one')
        with closing(storage.open_database(self.path)) as db:
            self.assertEqual(run_store.get(db, OWNER, 'child').parent_run_id, 'one')

    def test_no_phantom_attempts_or_invented_history(self):
        with closing(self.legacy()) as db, db:
            db.executemany("""INSERT INTO tasks(id,scope,session,status,reason,kind,limits_json,updated)
                VALUES(?,'local','main',?,?,?,'{}',1)""", [
                ('queue', 'PENDING', None, 'foreground'),
                ('work', 'COMPLETED', 'NORMAL', 'foreground'),
                ('bg', 'RUNNING', None, 'background'),
            ])
            db.executemany("""INSERT INTO task_runs(id,task,started,reason,tokens,result_key)
                VALUES(?,?,1,?,?,?)""", [
                ('question', 'work', 'Q123', 1, None),
                ('a', 'work', 'USER_PAUSE', 3, None),
                ('b', 'work', 'MODEL_ERROR', 5, None),
                ('c', 'work', 'NORMAL', 7, 'answer'),
                ('d', 'bg', None, 0, None),
            ])
            db.execute("""INSERT INTO task_questions(code,task,delivery,goal,body,options,expires,answer)
                          VALUES('Q123','work','question',1,'why','[]',0,'input')""")
        for _ in range(2):
            with closing(storage.open_database(self.path)) as db:
                self.assertEqual(db.execute('SELECT count(*) FROM runs').fetchone()[0], 5)
                question = run_store.get(db, OWNER, 'question')
                self.assertEqual((question.status, question.reason), ('WAITING_USER', 'WAITING_USER'))
                a, b, c, d = [run_store.get(db, OWNER, uid) for uid in 'abcd']
                self.assertEqual((a.status, b.status, c.status), ('PAUSED', 'UNKNOWN', 'COMPLETED'))
                self.assertEqual((b.reason, b.tokens, c.result_key), ('MODEL_ERROR', 5, 'answer'))
                self.assertEqual((d.mode, d.status), ('background', 'RUNNING'))
                self.assertFalse(any(r.resumed_from or r.retry_of for r in (a, b, c, d)))
                self.assertEqual(db.execute('PRAGMA integrity_check').fetchone(), ('ok',))

    def test_orphan_aborts_upgrade(self):
        with closing(self.legacy()) as db, db:
            db.execute("INSERT INTO task_runs(id,task,started) VALUES('r','missing',1)")
        with self.assertRaises(sqlite3.IntegrityError):
            storage.open_database(self.path)
        with closing(sqlite3.connect(self.path)) as db:
            self.assertEqual(db.execute('PRAGMA user_version').fetchone(), (13,))
            self.assertFalse(db.execute("SELECT 1 FROM sqlite_master WHERE name='runs'").fetchone())
            self.assertEqual(db.execute('SELECT id FROM task_runs').fetchone(), ('r',))

    def test_crash_and_late_accounting_keep_original_attempt(self):
        from runtime import recover

        with closing(self.legacy()) as db, db:
            db.execute("""INSERT INTO tasks(id,scope,session,status,limits_json,updated)
                          VALUES('work','local','main','RUNNING','{}',1)""")
            db.execute("INSERT INTO task_runs(id,task,started) VALUES('r','work',1)")
        with closing(storage.open_database(self.path)) as db, db:
            recover(db, 'local')
            db.execute("UPDATE task_runs SET tokens=72 WHERE id='r'")
            r = run_store.get(db, OWNER, 'r')
            self.assertEqual((r.status, r.reason, r.tokens), ('INTERRUPTED', 'PROCESS_CRASH', 72))
            self.assertTrue(r.incomplete)
            self.assertIsNotNone(r.ended)
            run_store.start(db, OWNER, 'next', started=2, mode='foreground', pid=2,
                            limits={}, resumed_from='r')
            with self.assertRaises(sqlite3.IntegrityError):
                run_store.start(db, OWNER, 'duplicate', started=3, mode='background', pid=2,
                                limits={}, resumed_from='r')
