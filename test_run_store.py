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
        from recovery import recover

        with closing(self.legacy()) as db, db:
            db.execute("""INSERT INTO tasks(id,scope,session,status,limits_json,updated)
                          VALUES('work','local','main','RUNNING','{}',1)""")
            db.execute("INSERT INTO task_runs(id,task,started) VALUES('r','work',1)")
        with closing(storage.open_database(self.path)) as db, db:
            recover(db, 'local')
            db.execute("UPDATE runs SET tokens=72 WHERE id='r'")
            r = run_store.get(db, OWNER, 'r')
            self.assertEqual((r.status, r.reason, r.tokens), ('INTERRUPTED', 'PROCESS_CRASH', 72))
            self.assertTrue(r.incomplete)
            self.assertIsNotNone(r.ended)
            run_store.start(db, OWNER, 'next', started=2, mode='foreground', pid=2,
                            limits={}, resumed_from='r')
            with self.assertRaises(sqlite3.IntegrityError):
                run_store.start(db, OWNER, 'duplicate', started=3, mode='background', pid=2,
                                limits={}, resumed_from='r')

    def seed_v15(self):
        with closing(self.legacy()) as db, db:
            db.execute("""INSERT INTO tasks(id,scope,session,status,reason,limits_json,updated,guard)
                          VALUES('work','local','main','PAUSED','USER_PAUSE','{}',1,'{}')""")
            for uid in ('old', 'last'):
                db.execute("INSERT INTO task_runs(id,task,started,reason) VALUES(?,'work',1,'USER_PAUSE')", (uid,))
            db.execute("""INSERT INTO task_ops(id,task,run,batch,call_id,name,args,state,result)
                          VALUES('op','work','old',1,'call','read_file','{}','SUCCEEDED','text')""")
            db.execute("INSERT INTO tool_decisions VALUES('op',NULL,'AUTO',1,1)")
            db.execute("INSERT INTO plans VALUES('work',1,1,'{}')")
            db.execute("INSERT INTO plan_checks VALUES('work',1,'check')")
            db.execute("INSERT INTO history_limits VALUES('work',7)")
            db.execute("INSERT INTO file_backups VALUES('b','work','a.md',X'6162','hash',1)")
            db.execute("INSERT INTO task_inputs VALUES('input','work',0,'read')")
        with closing(sqlite3.connect(self.path)) as db, storage.transaction(db):
            for migration in storage.MIGRATIONS[13:15]:
                migration(db)
            db.execute('PRAGMA user_version=15')

    def test_v15_journal_preserves_origin_without_inventing_approval_or_backup_links(self):
        from run_journal import HISTORY, revision
        self.seed_v15()
        with closing(storage.open_database(self.path)) as db, db:
            self.assertEqual(db.execute("""SELECT run_id,result,decision FROM operations o
                JOIN tool_decisions d ON d.op=o.id""").fetchall(), [('old', 'text', 'AUTO')])
            self.assertEqual(db.execute("SELECT last_turn,guard FROM runs WHERE id='last'").fetchone(), (7, '{}'))
            for table in ('plans', 'plan_checks'):
                self.assertEqual(db.execute(f'SELECT run_id,inherited FROM {table}').fetchall(), [('last', 1)])
            self.assertEqual(db.execute('SELECT op,scope,session,original FROM file_backups').fetchone(),
                             (None, 'local', 'main', b'ab'))
            run_store.start(db, OWNER, 'next', mode='foreground', started=3, limits={}, pid=2,
                            resumed_from='last')
            self.assertEqual(revision(db, 'next'), 1)
            self.assertEqual(db.execute(HISTORY + 'SELECT id FROM operations WHERE run_id IN history',
                                        ('next',)).fetchall(), [('op',)])
            self.assertEqual(db.execute('PRAGMA integrity_check').fetchone(), ('ok',))

    def test_v15_mismatched_operation_aborts_atomically(self):
        self.seed_v15()
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("UPDATE task_ops SET run='missing'")
        with self.assertRaises(sqlite3.IntegrityError):
            storage.open_database(self.path)
        with closing(sqlite3.connect(self.path)) as db:
            self.assertEqual(db.execute('PRAGMA user_version').fetchone(), (15,))
            self.assertEqual(db.execute('SELECT run FROM task_ops').fetchone(), ('missing',))
            self.assertFalse(db.execute("SELECT 1 FROM sqlite_master WHERE name='prior_attempts'").fetchone())

    def test_detached_crash_recovery_is_scoped_and_idempotent(self):
        import os
        from recovery import recover

        with closing(storage.open_database(self.path)) as db:
            with db:
                for uid in ('cancel', 'pause', 'shutdown', 'crash', 'live', 'foreign'):
                    owner = ('elsewhere', 'main') if uid == 'foreign' else OWNER
                    run_store.start(db, owner, uid, mode='background', started=1, limits={},
                                    pid=os.getpid() if uid == 'live' else None)
                db.execute("UPDATE runs SET status='CANCELLING',reason='USER_STOP' WHERE id='cancel'")
                db.execute("UPDATE runs SET status='PAUSING',reason='USER_PAUSE' WHERE id='pause'")
                db.execute("UPDATE runs SET status='PAUSING',reason='SYSTEM_SHUTDOWN' WHERE id='shutdown'")
                db.executemany("""INSERT INTO operations(id,run_id,batch,call_id,name,args,state)
                                  VALUES(?, ?,1,'call','write','{}',?)""",
                               [('a','crash','RUNNING'), ('b','crash','PENDING'), ('c','live','PENDING')])
                db.execute("INSERT INTO tool_decisions VALUES('b','code','WAITING',1,NULL)")
            recover(db, 'local')
            recover(db, 'local')
            self.assertEqual(dict(db.execute('SELECT id,status FROM runs')), {
                'cancel': 'CANCELLED', 'pause': 'PAUSED', 'shutdown': 'INTERRUPTED', 'crash': 'INTERRUPTED',
                'live': 'RUNNING', 'foreign': 'RUNNING'})
            self.assertEqual(dict(db.execute('SELECT id,state FROM operations')),
                             {'a': 'UNKNOWN', 'b': 'CANCELLED', 'c': 'PENDING'})
            self.assertEqual(db.execute('SELECT decision FROM tool_decisions').fetchone(), ('CANCELLED',))
            self.assertEqual(set(db.execute('SELECT run_id FROM run_checkpoints')), {('pause',), ('shutdown',), ('crash',)})

    def test_upgrade_background_history_and_delegations(self):
        with closing(self.legacy()) as db, db:
            db.executemany("""INSERT INTO tasks(id,scope,session,status,limits_json,updated,kind,answer)
                VALUES(?,'local','main','COMPLETED','{}',1,?,?)""",
                [('job', 'background', 'final'), ('work', 'foreground', 'summary')])
            db.executemany("INSERT INTO task_runs(id,task,started,reason) VALUES(?,?,1,?)",
                           [('first', 'job', 'USER_PAUSE'), ('last', 'job', 'NORMAL'),
                            ('root', 'work', 'NORMAL')])
            db.execute("""INSERT INTO delegations(id,parent,revision,op,spec,state,run,report)
                VALUES('b','work',1,'op','{}','COMPLETED','root','report')""")
            for migration in storage.MIGRATIONS[13:17]:
                migration(db)
            db.execute('PRAGMA user_version=17')
        with closing(storage.open_database(self.path)) as db:
            self.assertEqual(db.execute('SELECT b.run_id,b.context_id,r.answer FROM background_runs b JOIN runs r ON r.id=b.run_id ORDER BY b.run_id')
                             .fetchall(), [('first', 'job', None), ('last', 'job', 'final')])
            self.assertEqual(db.execute('SELECT parent,report FROM delegations').fetchall(), [('root', 'report')])
            self.assertFalse(db.execute('SELECT id FROM runs WHERE parent_run_id IS NOT NULL').fetchall())

    def test_child_cannot_create_grandchild_or_claim_own_checkpoint(self):
        with closing(storage.open_database(self.path)) as db, db:
            def start(uid, **links):
                run_store.start(db, OWNER, uid, started=1, mode='foreground', pid=2, limits={}, **links)

            start('root')
            start('child', parent_run_id='root')
            with self.assertRaises(ValueError):
                start('nested', parent_run_id='child')
            db.execute("UPDATE runs SET status='INTERRUPTED' WHERE id='root'")
            self.assertEqual(db.execute('SELECT run_id FROM run_checkpoints').fetchall(), [('root',)])
            with self.assertRaises(ValueError):
                start('bypass', resumed_from='child')

    def test_v19_retirement_preserves_history_without_mutable_mirrors(self):
        with closing(self.legacy()) as db, db:
            db.execute("""INSERT INTO tasks(id,scope,session,status,reason,limits_json,updated,answer,retries)
                VALUES('work','local','main','COMPLETED','NORMAL','{}',42,'final',2)""")
            db.executemany("INSERT INTO task_runs(id,task,started,reason,tokens) VALUES(?,'work',1,?,?)",
                           [('a','USER_PAUSE',10), ('b','NORMAL',20)])
            for migration in storage.MIGRATIONS[13:19]:
                migration(db)
            db.execute('PRAGMA user_version=19')
        with closing(storage.open_database(self.path)) as db, db:
            self.assertEqual(db.execute("SELECT id,answer,tokens,retries FROM runs ORDER BY execution_seq").fetchall(),
                             [('a', None, 10, 0), ('b', 'final', 20, 2)])
            self.assertEqual(db.execute("SELECT run_id,answer FROM run_heads_view").fetchone(), ('b', 'final'))
            self.assertEqual(db.execute("SELECT answer FROM archive_v19_tasks").fetchone(), ('final',))
            self.assertEqual(db.execute("SELECT count(*) FROM archive_v19_task_runs").fetchone(), (2,))
            self.assertEqual(db.execute("SELECT type FROM sqlite_master WHERE name IN ('tasks','task_runs')")
                             .fetchall(), [('view',), ('view',)])
            with self.assertRaises(sqlite3.OperationalError):
                db.execute("UPDATE tasks SET status='RUNNING'")
            self.assertEqual(db.execute('PRAGMA integrity_check').fetchone(), ('ok',))
