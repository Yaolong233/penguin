"""Regression tests at application, command and storage boundaries."""

from contextlib import closing
import os
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from agent import CLI, SessionManager
from application import ModelProfile, RuntimeConfig, build_agent, make_agent
from budget import ContextBudget
from commands import LocalCommands
import storage
from run_manager import RunManager
from tool_registry import Tool
from workspace import Workspace


class StorageTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / 'sessions.db'

    def test_failed_upgrade_rolls_back_schema_data_and_version(self):
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute('CREATE TABLE turns(root,name,q,a)')
            db.execute("INSERT INTO turns VALUES('a','one','q','a')")
            db.execute("INSERT INTO turns VALUES('b','two','q','a')")

        def fail(db):
            db.execute('DELETE FROM turns')
            raise RuntimeError('upgrade interrupted')

        with patch.object(storage, 'MIGRATIONS', (*storage.MIGRATIONS, fail)):
            with self.assertRaisesRegex(RuntimeError, 'interrupted'):
                storage.open_database(self.path)
        with closing(sqlite3.connect(self.path)) as db:
            self.assertEqual(db.execute('PRAGMA user_version').fetchone(), (0,))
            self.assertEqual(len(db.execute('PRAGMA table_info(turns)').fetchall()), 4)
            self.assertFalse(db.execute("SELECT 1 FROM sqlite_master WHERE name='tasks'").fetchone())
        with closing(storage.open_database(self.path)) as db:
            self.assertEqual(
                db.execute('SELECT scope,name FROM sessions ORDER BY scope').fetchall(),
                [('a', 'one'), ('b', 'two')],
            )
            keys = db.execute('SELECT rowid,result_key FROM turns ORDER BY rowid').fetchall()
            self.assertEqual(len({key for _, key in keys}), 2)
        with closing(storage.open_database(self.path)) as db:
            self.assertEqual(keys, db.execute('SELECT rowid,result_key FROM turns ORDER BY rowid').fetchall())
            self.assertEqual(db.execute('PRAGMA user_version').fetchone(), (len(storage.MIGRATIONS),))

    def test_upgrade_preserves_legacy_usage_and_replaces_old_trace_trigger(self):
        with closing(sqlite3.connect(self.path)) as db, db:
            for migration in storage.MIGRATIONS[:11]:
                migration(db)
            db.execute('PRAGMA user_version=11')
            db.execute("""INSERT INTO budget_holds VALUES('id','root','main','day',50,'MEASURED',15,0,'legacy')""")
            db.execute("""CREATE TRIGGER event_deliveries_insert AFTER INSERT ON deliveries BEGIN
                INSERT INTO run_events(root,kind,state) VALUES(NEW.task,'delivery',NEW.state); END""")
        with closing(storage.open_database(self.path)) as db, db:
            self.assertEqual(db.execute('SELECT tokens,run_id FROM budget_holds').fetchone(), (15, None))
            db.execute("""INSERT INTO deliveries(id,task,scope,session,body)
                          VALUES('id','root','scope','main','body')""")
            self.assertEqual(db.execute('SELECT count(*) FROM run_events').fetchone(), (1,))
            self.assertEqual(db.execute('PRAGMA integrity_check').fetchone(), ('ok',))

    def test_v20_submission_keeps_its_original_untargeted_receipt(self):
        with closing(sqlite3.connect(self.path)) as db, db:
            for migration in storage.MIGRATIONS[:20]:
                migration(db)
            db.execute('PRAGMA user_version=20')
            db.execute("INSERT INTO local_submissions VALUES('s','main','req','i','interrupt','started')")
        with closing(storage.open_database(self.path)) as db:
            self.assertEqual(db.execute('SELECT * FROM local_submissions').fetchone(),
                             ('s', 'main', 'req', 'i', 'interrupt', 'started', None))

    def test_future_database_is_left_untouched(self):
        with closing(sqlite3.connect(self.path)) as db:
            db.execute('PRAGMA user_version=9999')
        with self.assertRaisesRegex(ValueError, '9999'):
            storage.open_database(self.path)
        with closing(sqlite3.connect(self.path)) as db:
            self.assertEqual(db.execute('PRAGMA user_version').fetchone(), (9999,))
            self.assertFalse(db.execute('SELECT 1 FROM sqlite_master').fetchone())

    def test_inner_save_does_not_commit_outer_transaction(self):
        sessions = SessionManager(self.path, Workspace(self.path.parent))
        with closing(sessions.db) as db:
            name = sessions.resolve(CLI)
            with self.assertRaisesRegex(RuntimeError, 'abort'):
                with storage.transaction(db):
                    sessions.save(CLI, name, 'one', 'answer')
                    with self.assertRaisesRegex(ValueError, 'failed'):
                        sessions.save(CLI, name, 'two', 'answer', commit=self.fail_commit)
                    self.assertEqual(db.execute('SELECT q FROM turns').fetchall(), [('one',)])
                    raise RuntimeError('abort')
            self.assertFalse(db.execute('SELECT 1 FROM turns').fetchone())

    @staticmethod
    def fail_commit():
        raise ValueError('failed')


class ApplicationTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.ws = Workspace(tmp.name)
        self.sessions = SessionManager(':memory:', self.ws)
        self.addCleanup(self.sessions.db.close)
        self.output = []

    def test_profile_survives_a_wrapped_model_and_window_override(self):
        with patch.dict(os.environ, ASSISTANT_MODEL='deepseek-flash'):
            profile = ModelProfile.configured()

        def wrapped(*args, **kwargs):
            raise AssertionError('unexpected model call')

        agent = make_agent(self.sessions, self.ws, wrapped, profile=profile, skills_enabled=False)
        self.assertEqual(agent.loop.context.window, 1_000_000)
        self.assertTrue(agent.builder.quote_history)
        agent = make_agent(
            self.sessions,
            self.ws,
            wrapped,
            profile=profile,
            context=ContextBudget(32000),
            skills_enabled=False,
        )
        self.assertEqual(agent.loop.context.window, 32000)

    def test_mcp_grant_is_local_to_one_build(self):
        class Remote(Tool):
            original = 'check'

        tool = Remote('remote_check', 'mock', lambda: 'ok', {})
        server = SimpleNamespace(tools=[tool], allow={'check'})
        config = RuntimeConfig(
            plugins=(str(Path(__file__).resolve().parents[1] / 'examples' / 'plugins' / 'date_tools.py'),), skills=False
        )
        agent = build_agent(self.sessions, self.ws, config, [server], self.output.append)
        self.assertTrue(agent.loop.execute.allowed('shift_date'))
        self.assertTrue(agent.loop.execute.allowed('remote_check'))
        self.assertIn('remote_check', agent.loop.execute.reviewed)
        self.assertEqual(config.allowed, ())
        other = build_agent(self.sessions, self.ws, config, [], self.output.append)
        self.assertFalse(other.loop.execute.allowed('remote_check'))

    async def test_local_commands_without_terminal_or_network(self):
        agent = build_agent(
            self.sessions, self.ws, RuntimeConfig(skills=False, memory=False), [], self.output.append
        )
        manager = RunManager(agent, lambda *_: None)
        self.addAsyncCleanup(manager.close)
        commands = LocalCommands(manager, self.ws, [], False, self.output.append)
        self.addAsyncCleanup(commands.close)
        commands.startup(True)
        for line in (
            '/new study',
            '/switch main',
            '/list',
            '/skills',
            '/bg test',
            '/queue test',
            '/synthesize a b',
        ):
            await commands.execute(line)
        self.assertIn('* main', self.output)
        self.assertIn('  study', self.output)
        self.assertIn('技能已关闭。', self.output)
        self.assertEqual(self.output.count('执行任务需要 --online。'), 2)
        self.assertIn('模型分析需要 --online 并启用长期记忆。', self.output)
        self.assertFalse(manager.rows(manager.key(CLI)))
