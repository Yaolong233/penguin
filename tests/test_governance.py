import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stdout
import io
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import AsyncMock

from agent import CLI, AgentRequest, SessionManager
from application import make_agent
import governance
from run_manager import RunManager
from tests.test_delegation import answer
from workspace import Workspace


class Governance(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.ws = Workspace(Path(tmp.name))
        self.path = self.ws.root / 'db'
        self.sessions = SessionManager(self.path, self.ws)
        self.db = self.sessions.db
        self.addCleanup(self.db.close)
        self.model = AsyncMock(return_value=answer('ok'))
        self.agent = make_agent(
            self.sessions, self.ws, self.model, trace=lambda _: None, config_dir=self.ws.root
        )

    def admin(self, *args):
        output = io.StringIO()
        with redirect_stdout(output):
            governance.admin(self.path, args)
        return output.getvalue()

    def test_cross_process_and_one_settlement(self):
        self.admin('limit', '100', '--zone', 'Asia/Shanghai')
        script = """
import sqlite3,sys,governance
db=sqlite3.connect(sys.argv[1])
try:
    print(governance.reserve(db,'main',70))
except ValueError:
    print('no')
finally:
    db.close()
"""

        def compete():
            return subprocess.check_output(
                [sys.executable, '-B', '-S', '-c', script, str(self.path)],
                text=True,
                cwd=Path(__file__).resolve().parents[1] / 'src',
                timeout=10,
            ).strip()

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = [pool.submit(compete) for _ in range(2)]
            denied, uid = sorted((job.result() for job in results), key=len)
        self.assertEqual(denied, 'no')
        self.assertEqual(len(uid), 32)
        with self.assertRaises(ValueError):
            governance.reserve(self.db, 'branch', 31)
        self.assertEqual(governance.settle(self.db, uid, answer('ok'), 10), 1)
        self.assertEqual(governance.settle(self.db, uid, answer('ok'), 10), 0)
        governance.reserve(self.db, 'branch', 85)
        status = self.admin('status')
        self.assertIn('实测 15', status)
        self.assertIn('未知预留 85', status)

    async def test_missing_configuration_does_not_reserve(self):
        from provider import chat
        from functools import partial
        from unittest.mock import patch

        with patch.dict('os.environ', ASSISTANT_MODEL='', ASSISTANT_API_KEY=''):
            for model in (chat, partial(chat, model=None)):
                with self.assertRaises(ValueError):
                    await governance.generate(self.agent.loop, 'main', model, [], tools=[],
                                              max_tokens=100, timeout=1)
        self.assertEqual(self.db.execute('SELECT count(*) FROM budget_holds').fetchone(), (0,))

    async def test_quota_rejects_before_transport_and_recovers(self):
        self.admin('limit', '1')
        request = AgentRequest('hi', CLI)
        result = await self.agent.process(request)
        self.assertIn('额度不足', result.content)
        self.model.assert_not_called()
        self.admin('limit', '0')
        self.assertEqual((await self.agent.process(request)).content, 'ok')
        self.assertIn('实测 15', self.admin('status'))

    async def test_stop_interrupts_model_and_keeps_unknown_hold(self):
        started = asyncio.Event()

        async def wait(*args, **kwargs):
            started.set()
            await asyncio.Event().wait()

        self.model.side_effect = wait
        manager = RunManager(self.agent, lambda *_: None)
        self.addAsyncCleanup(manager.close)
        key = manager.key(CLI)
        manager.submit(key, 'test')
        run = manager.active[key]
        await asyncio.wait_for(started.wait(), 2)
        self.admin('stop')
        await asyncio.wait_for(run.worker, 2)
        self.assertEqual(self.db.execute('SELECT state FROM budget_holds').fetchone(), ('HELD',))
        self.assertEqual(self.db.execute('SELECT reason FROM run_heads_view').fetchone(), ('EMERGENCY_STOP',))
        with self.assertRaises(ValueError):
            manager.submit(key, 'second')
        self.admin('resume')
        with self.assertRaises(ValueError):
            governance.require_active(self.db, run.epoch)
        self.model.side_effect = None
        manager.submit(key, 'third')
        await manager.active[key].worker
        self.assertEqual(self.model.await_count, 2)

    def test_late_settlement_uses_original_budget_and_actor_without_task(self):
        import diagnostics
        import run_store
        db = self.db
        with db:
            for uid, parent in [('one', None), ('child', 'one')]:
                run_store.start(db, ('here', 'main'), uid, parent_run_id=parent, started=1,
                                mode='foreground', limits={}, pid=None)
        root = governance.ROOT.set(('one', governance.require_active(db)))
        actor = diagnostics.RUN.set('child')
        try:
            request = governance.reserve(db, 'branch', 100)
        finally:
            diagnostics.RUN.reset(actor)
            governance.ROOT.reset(root)
        with db:
            db.execute("UPDATE runs SET status='COMPLETED' WHERE id='child'")
            db.execute("UPDATE runs SET status='PAUSED' WHERE id='one'")
            run_store.start(db, ('here', 'main'), 'next', resumed_from='one', started=2,
                            mode='foreground', limits={}, pid=None)
        self.assertTrue(governance.settle(db, request, answer('ok'), 10))
        self.assertFalse(governance.settle(db, request, answer('duplicate'), 100))
        self.assertEqual(db.execute('SELECT root,run_id,actor_run_id,tokens FROM budget_holds').fetchall(),
                         [('one', 'one', 'child', 15)])
        self.assertEqual(db.execute("SELECT tokens FROM runs WHERE id='child'").fetchone(), (15,))
        self.assertEqual(db.execute('SELECT id,tokens FROM runs WHERE parent_run_id IS NULL ORDER BY rowid')
                         .fetchall(), [('one', 15), ('next', 0)])
        self.assertEqual(db.execute("SELECT run_id,state FROM run_events WHERE kind='model' ORDER BY seq")
                         .fetchall(), [('child', 'HELD'), ('child', 'MEASURED')])

    def test_one_shared_limit_includes_live_slices_and_late_settlement(self):
        import diagnostics
        import run_store
        from budget import ExecutionBudget, Limits
        from types import SimpleNamespace
        db = self.db
        with db:
            for uid, parent, cap in [('root', None, 100), ('child', 'root', 60)]:
                run_store.start(db, ('here', 'main'), uid, parent_run_id=parent, started=1,
                                mode='foreground', limits={'tokens': cap}, pid=None)
        run = SimpleNamespace(db=db, id='root', budget=ExecutionBudget(Limits(tokens=100)))
        run.budget.usage.incomplete = True
        root = governance.ROOT.set(('root', governance.require_active(db)))
        actor = diagnostics.RUN.set('child')
        try:
            request = governance.reserve(db, 'branch', 50)
            diagnostics.RUN.set('root')
            governance.reserve(db, 'main', 40)
            governance.reconcile_budget(run)
            self.assertEqual(run.budget.usage.total, 100)
            with self.assertRaisesRegex(ValueError, '本次执行'):
                governance.reserve(db, 'main', 11)
            with db:
                db.execute("UPDATE runs SET status='FAILED' WHERE id='child'")
            governance.reconcile_budget(run)
            self.assertEqual(run.budget.usage.total, 90)
            self.assertTrue(governance.settle(db, request, answer('ok'), 10))
            governance.reconcile_budget(run)
            self.assertEqual(run.budget.usage.total, 55)
            governance.reserve(db, 'main', 45)
            self.assertEqual(db.execute('SELECT sum(tokens) FROM budget_holds').fetchone(), (100,))
        finally:
            diagnostics.RUN.reset(actor)
            governance.ROOT.reset(root)
