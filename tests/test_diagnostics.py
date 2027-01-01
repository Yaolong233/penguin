import asyncio
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from agent import CLI, SessionManager
from application import make_agent
from commands import LocalCommands
import diagnostics
from run_manager import RunManager
from tests.test_delegation import answer, calls
from tests.test_gateway import OWNER
from workspace import Workspace


class Diagnostics(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.ws = Workspace(self.root)
        self.sessions = SessionManager(self.root / 'db', self.ws)
        self.db = self.sessions.db
        self.addCleanup(self.db.close)
        self.sent = []
        self.marker = 'SECRET_TOKEN_123456'
        self.target = self.root / (self.marker + '.txt')
        self.count = 0

        async def model(messages, **kwargs):
            self.count += 1
            if self.count == 1:
                return calls(('create_file', dict(path=self.target.name, content=self.marker)))
            return answer('done ' + self.marker)

        agent = make_agent(
            self.sessions,
            self.ws,
            model,
            trace=lambda _: None,
            config_dir=self.root,
            allow_effects=['create_file'],
        )
        self.manager = RunManager(agent, lambda k, text: '待审批' in text)
        self.addAsyncCleanup(self.manager.close)
        self.key = self.manager.key(CLI)
        self.console = LocalCommands(self.manager, self.ws, [], False, self.sent.append)

    async def execute(self):
        self.manager.submit(self.key, self.marker)
        run = self.manager.active[self.key]

        async def approve():
            await run.wait_for_review()
            code = run.review.code
            self.manager.control(self.key, '/approve', code)
            await run.worker
            return code

        code = await asyncio.wait_for(approve(), 3)
        return run, code

    async def test_write_then_delivery_failure_and_redacted_export(self):
        run, code = await self.execute()
        self.assertEqual(self.target.read_text(), self.marker)
        await self.console.execute('/trace ' + run.id + ' --timing')
        text = self.sent[-1]
        for token in (
            'tool SUCCEEDED',
            'create_file',
            'approval APPROVED',
            'delivery RETRY',
            '/retry ' + run.id,
            '模型累计',
        ):
            self.assertIn(token, text)
        self.assertNotIn(self.marker, text)
        self.assertNotIn(self.marker, str(self.db.execute('SELECT * FROM run_events').fetchall()))
        # Clobbering the target before retry makes any accidental replay observable.
        self.target.write_text('changed')
        self.manager._notify = lambda *_: True
        await self.console.execute('/retry ' + run.id)
        self.assertEqual(self.count, 2)
        self.assertEqual(self.target.read_text(), 'changed')
        await self.console.execute('/trace ' + run.timeline_id + ' --export')
        path = Path(self.sent[-1].split(' ', 1)[1])
        self.addCleanup(path.unlink)
        self.assertEqual((await asyncio.to_thread(path.stat)).st_mode & 0o077, 0)
        raw = await asyncio.to_thread(path.read_text)
        for secret in (self.marker, str(self.root), run.id, run.timeline_id, code):
            self.assertNotIn(secret, raw)
        events = json.loads(raw)['events']
        self.assertEqual([e['seq'] for e in events], list(range(1, len(events) + 1)))
        self.assertEqual(
            [e['status'] for e in events if e['type'] == 'delivery'],
            ['PENDING', 'SENDING', 'RETRY', 'SENDING', 'ACKED'],
        )
        self.assertEqual([e['request_id'] for e in events if e['type'] == 'model'], [1, 1, 2, 2])
        self.assertEqual(sum(e['type'] == 'tool' and e['status'] == 'SUCCEEDED' for e in events), 1)
        await self.console.execute('/usage today')
        self.assertIn('实测 30 Token', self.sent[-1])
        await self.console.execute('/capabilities create_file')
        self.assertIn('逐次审批', self.sent[-1])

    async def test_scope_redaction_and_retention(self):
        run, _ = await self.execute()
        for cmd in ('/usage', '/trace', '/capabilities'):
            with self.assertRaises(PermissionError):
                self.manager.control((OWNER, 'main'), cmd, run.timeline_id)
        self.sessions.create(CLI, 'other')
        with self.assertRaises(ValueError):
            self.manager.control(self.manager.key(CLI), '/trace', run.timeline_id + ' --export')
        with self.db:
            self.db.execute('UPDATE run_events SET component=?,state=?', (self.marker, self.marker))
        self.assertNotIn(self.marker, self.manager.control(self.key, '/trace', run.timeline_id))
        with self.db:
            self.db.execute('UPDATE run_events SET stamp=1')
            diagnostics.prune(self.db)
        self.assertIn('无可用', self.manager.control(self.key, '/trace', run.timeline_id))
        self.assertEqual(self.db.execute('SELECT state FROM deliveries').fetchone(), ('RETRY',))
        self.assertEqual(self.db.execute('SELECT count(*) FROM budget_holds').fetchone(), (2,))
        self.assertEqual(self.db.execute('SELECT decision FROM tool_decisions').fetchone(), ('APPROVED',))

    async def test_trace_rejection_preserves_authorization_and_accounting(self):
        with self.db:
            self.db.execute("""CREATE TRIGGER trace_fault BEFORE INSERT ON run_events
                BEGIN SELECT RAISE(ABORT,'injected trace failure'); END""")
        await self.execute()
        self.assertTrue(self.target.exists())
        self.assertEqual(self.db.execute('SELECT count(*) FROM run_events').fetchone(), (0,))
        self.assertEqual(self.db.execute('SELECT decision FROM tool_decisions').fetchone(), ('APPROVED',))
        self.assertEqual(self.db.execute('SELECT calls,tokens FROM runs WHERE parent_run_id IS NULL').fetchone(), (2, 30))

    async def test_failed_model_has_no_raw_exception(self):
        async def fail(*args, **kwargs):
            raise RuntimeError(self.marker)

        self.manager.agent.loop.model = fail
        self.manager.submit(self.key, 'hello')
        run = self.manager.active[self.key]
        await run.worker
        text = self.manager.control(self.key, '/trace', run.timeline_id)
        self.assertIn('model ERROR', text)
        self.assertNotIn(self.marker, text)
        self.assertIn('未知预留', diagnostics.today(self.db))
