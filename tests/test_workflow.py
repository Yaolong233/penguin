import asyncio
import json
from pathlib import Path
import threading
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from agent import CLI, SessionManager
from application import make_agent
from gateway import Gateway, Incoming
from run_manager import Channel, RunManager
from tests.test_gateway import FakeAdapter, OWNER, OTHER
from tests.test_delegation import answer, calls
from workspace import Workspace, load
from runtime import operation_id

ASK = ('ask_user', dict(question='选择版本？', options='稳定|实验'))
READ = ('read_file', dict(path='a.md'))


def plan(version, *steps):
    return ('update_plan', dict(version=version, steps=json.dumps(steps)))


class Workflow(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.ws = Workspace(self.root)
        for c in 'ab':
            (self.root / f'{c}.md').write_text('file-' + c)
        self.script = []
        self.requests = []
        self.events = []
        self.open()

    def open(self):
        sessions = SessionManager(self.root / 'db', self.ws)
        self.db = sessions.db
        self.addCleanup(self.db.close)
        self.agent = make_agent(
            sessions,
            self.ws,
            self.model,
            trace=lambda *_: None,
            config_dir=self.root / 'none',
            workflow=True,
            allow_effects=['create_file'],
        )
        self.m = RunManager(self.agent, lambda _, msg: self.events.append(msg))
        self.addAsyncCleanup(self.m.close)
        self.key = self.m.key(CLI)

    async def model(self, messages, **options):
        self.requests.append(messages)
        reply = self.script.pop(0)
        return reply() if callable(reply) else reply

    async def submit(self, *script):
        self.script.extend(script)
        self.m.submit(self.key, 'test')
        run = self.m.active[self.key]
        await run.worker
        return run.timeline_id

    def one(self, sql):
        return self.db.execute(sql).fetchone()[0]

    async def test_question_restart_and_history(self):
        task = await self.submit(calls(ASK, READ))
        self.assertEqual(self.one('SELECT status FROM run_heads_view'), 'WAITING_USER', self.events)
        self.assertEqual(self.one("SELECT state FROM operations WHERE name='read_file'"), 'CANCELLED')
        self.assertEqual(self.one('SELECT count(*) FROM turns'), 0)
        code = self.one('SELECT code FROM run_questions')
        await self.m.close()
        self.open()
        await self.submit(answer('UNRELATED'))
        self.script.append(answer('done'))
        self.m.control(self.key, '/answer', code + ' 1')
        with self.assertRaises(ValueError):
            self.m.control(self.key, '/answer', code + ' 2')
        await self.m.active[self.key].worker
        self.assertIn('稳定', self.requests[-1][-1]['content'])
        self.assertNotIn('UNRELATED', str(self.requests[-1]))
        self.assertEqual(
            self.db.execute('SELECT status FROM run_heads_view WHERE id=?', (task,)).fetchone()[0],
            'COMPLETED',
            self.events,
        )
        self.assertEqual(self.one('SELECT count(*) FROM runs WHERE parent_run_id IS NULL'), 3)

    async def test_change_rejects_prior_read_and_hides_result(self):
        await self.submit(calls(READ, ASK))
        old = self.one("SELECT id FROM operations WHERE name='read_file'")
        code = self.one('SELECT code FROM run_questions')
        self.script.extend([calls(plan(0, dict(id='B', text='check b', evidence=old))), answer('done')])
        self.m.control(self.key, '/change', code + ' 只核对 b.md')
        await self.m.active[self.key].worker
        self.assertNotIn('file-a', str(self.requests[-2]))
        self.assertEqual(self.one('SELECT count(*) FROM plans'), 0)
        self.assertNotEqual(self.one('SELECT status FROM run_heads_view'), 'COMPLETED')

    async def test_changed_file_invalidates_plan_on_answer(self):
        def complete():
            old = self.one("SELECT id FROM operations WHERE name='read_file'")
            return calls(plan(0, dict(id='A', text='check a', evidence=old)), ASK)

        await self.submit(calls(READ), complete)
        self.assertEqual(self.one('SELECT count(*) FROM plans'), 1)
        (self.root / 'a.md').write_text('new-version')
        self.script.extend([answer('done'), answer('done')])
        self.m.control(self.key, '/answer', self.one('SELECT code FROM run_questions') + ' 1')
        await self.m.active[self.key].worker
        self.assertNotIn('file-a', str(self.requests[-2]))
        self.assertNotIn('new-version', str(self.requests[-2]))
        self.assertNotEqual(self.one('SELECT status FROM run_heads_view'), 'COMPLETED')

    async def test_disabled_read_hides_journal_and_lookup(self):
        await self.submit(calls(READ, ASK))
        self.agent.loop.execute.revoked.add('read_file')
        self.script.append(answer('done'))
        self.m.control(self.key, '/answer', self.one('SELECT code FROM run_questions') + ' 1')
        run = self.m.active[self.key]
        await run.worker
        self.assertNotIn('file-a', str(self.requests[-1]))
        ref = self.one("SELECT ref FROM operations WHERE name='read_file'")
        self.assertIsNone(run.lookup(*ref.rsplit(':', 1)))

    async def test_invalid_and_stale_steps(self):
        item = dict(id='A', text='read')
        await self.submit(
            calls(plan(0, item)),
            calls(plan(1, dict(item, after=['A']))),
            calls(plan(0, item)),
            calls(plan(1, dict(item, evidence='unknown'))),
            answer('done'),
            answer('still done'),
        )
        self.assertEqual(self.one('SELECT count(*) FROM plans'), 1, self.events)
        self.assertEqual(self.one("SELECT count(*) FROM operations WHERE state='FAILED'"), 3)
        self.assertIn('缺少操作证据', self.one('SELECT answer FROM run_heads_view'))
        self.assertIn('read', self.m.control(self.key, '/plan'))

    async def test_overlapping_reads_and_plan(self):
        barrier = threading.Barrier(2, timeout=2)
        ids = {}

        def overlap(root, path):
            ids[path] = operation_id()
            barrier.wait()
            return load(root, path)

        item = dict(id='A', text='read')

        def complete():
            return calls(plan(1, dict(item, evidence=ids['a.md'])))

        with patch('workspace.load', overlap):
            await self.submit(
                calls(plan(0, item), READ, ('read_file', dict(path='b.md'))), complete, answer('done')
            )
        self.assertEqual(self.one('SELECT status FROM run_heads_view'), 'COMPLETED', self.events)
        self.assertEqual(len(set(ids.values())), 2)
        self.assertIn('file-a', self.requests[1][-2]['content'])
        self.assertIn('file-b', self.requests[1][-1]['content'])
        self.assertIn(ids['a.md'], self.m.control(self.key, '/plan'))

    async def test_expiry_and_cancel(self):
        task = await self.submit(calls(ASK))
        code = self.one('SELECT code FROM run_questions')
        with self.db:
            self.db.execute('UPDATE run_questions SET expires=0')
        with self.assertRaises(ValueError):
            self.m.control(self.key, '/answer', code + ' 1')
        self.m.control(self.key, '/stop', task)
        self.assertEqual(self.one('SELECT status FROM run_heads_view'), 'CANCELLED')

    async def test_remote_binding(self):
        g = Gateway(self.agent, FakeAdapter(OWNER), [OWNER, OTHER], channels={OWNER.channel: Channel()})
        self.addAsyncCleanup(g.close)
        self.script.extend([calls(ASK), answer('done')])
        first = await g.receive(Incoming(OWNER, 'event', 'request'))
        await g.manager.active[g.keys[OWNER]].worker
        code = self.one('SELECT code FROM run_questions')
        text = '答 ' + code + ' 2'
        await g.receive(Incoming(OTHER, 'bad', text))
        self.assertTrue((await g.receive(Incoming(OTHER, 'bad', text))).duplicate)
        self.assertEqual(self.one("SELECT status FROM run_heads_view WHERE kind='foreground'"), 'WAITING_USER')
        second = await g.receive(Incoming(OWNER, 'reply', text))
        self.assertTrue((await g.receive(Incoming(OWNER, 'reply', text))).duplicate)
        await asyncio.sleep(0)
        await g.manager.active[g.keys[OWNER]].worker
        self.assertEqual(
            self.db.execute(
                'SELECT input_id FROM delivery_sources WHERE delivery IN (SELECT id FROM runs WHERE parent_run_id IS NULL) ORDER BY rowid'
            ).fetchall(),
            [(first.input_id,), (second.input_id,)],
        )
        self.assertEqual(self.one("SELECT count(*) FROM run_heads_view WHERE kind='foreground'"), 1)
        self.assertEqual(self.one("SELECT count(*) FROM deliveries WHERE state='CANCELLED'"), 1)

    async def test_reconcile_requires_matching_bytes(self):
        self.script.extend([calls(('create_file', dict(path='new.md', content='ok'))), answer('done')])
        self.m.submit(self.key, 'write')
        run = self.m.active[self.key]
        await run.wait_for_review()
        self.m.control(self.key, '/approve', run.review.code)
        await run.worker
        with self.db:
            self.db.execute("UPDATE operations SET state='UNKNOWN'")
            self.db.execute("UPDATE runs SET status='INTERRUPTED', reason='PROCESS_CRASH'")
        path = self.root / 'new.md'
        path.write_text('changed')
        with self.assertRaises(ValueError):
            self.m.resume(self.key, run.timeline_id)
        self.assertEqual(path.read_text(), 'changed')
        path.write_text('ok')
        self.script.append(answer('checked'))
        self.m.resume(self.key, run.timeline_id)
        await self.m.active[self.key].worker
        self.assertEqual(self.one('SELECT state FROM operations'), 'SUCCEEDED')
        self.assertEqual(self.one('SELECT count(*) FROM operations'), 1)

    async def test_change_revokes_write_and_old_plan(self):
        await self.submit(calls(plan(0, dict(id='A', text='write')), ASK))
        code = self.one('SELECT code FROM run_questions')
        self.script.extend([calls(('create_file', dict(path='x.md', content='x'))), answer('no write')])
        self.m.control(self.key, '/change', code + ' 不写文件')
        await asyncio.wait_for(self.m.active[self.key].worker, 2)
        self.assertEqual(self.one("SELECT state FROM operations WHERE name='create_file'"), 'SKIPPED')
        self.assertNotIn('write', self.m.control(self.key, '/plan'))
        self.assertFalse((self.root / 'x.md').exists())

    async def test_only_owner_can_queue_and_withdraw_answer(self):
        from services import LocalService
        await self.submit(calls(ASK))
        code = self.one('SELECT code FROM run_questions')
        owner = self.m
        self.open()
        peer = self.m
        self.script.append(answer('other'))
        owner.submit(self.key, 'other')
        run = owner.active[self.key]
        for command in ('/answer', '/change'):
            with self.assertRaisesRegex(ValueError, '其他终端'):
                peer.control(self.key, command, code + ' 1')
        service = LocalService(owner, online=True)
        cursor = service.snapshot('main').cursor
        owner.control(self.key, '/answer', code + ' 1')
        uid = self.one('SELECT answer FROM run_questions')
        self.assertEqual(service.snapshot('main').pending_inputs, (uid,))
        with self.assertRaisesRegex(ValueError, '其他终端'):
            LocalService(peer, online=True).cancel_run('main', self.one('SELECT run_id FROM run_questions'))
        original = self.one('SELECT run_id FROM run_questions')
        events = service.events_after('main', cursor)[1]
        self.assertEqual([(e.kind, e.state) for e in events if e.kind in ('run', 'task', 'input')],
                         [('run', 'PENDING')])
        queued = service.run('main', original)
        self.assertEqual((queued.status, queued.reason), ('PENDING', None))
        with self.assertRaises(ValueError):
            service.resume_run('main', original)
        cursor = service.snapshot('main').cursor
        self.assertTrue(service.withdraw_input('main', uid))
        self.assertEqual(service.run('main', original).status, 'CANCELLED')
        self.assertEqual([(e.run_id, e.state) for e in service.events_after('main', cursor)[1]
                          if e.kind == 'run'], [(original, 'CANCELLED')])
        await run.worker
        self.assertFalse(owner.active)

    async def test_answer_keeps_plan_and_queues_behind_active(self):
        task = await self.submit(calls(plan(0, dict(id='A', text='read')), ASK))
        code = self.one('SELECT code FROM run_questions')
        self.script.extend([answer('other'), answer('done'), answer('done')])
        self.m.submit(self.key, 'other')
        other = self.m.active[self.key]
        self.m.control(self.key, '/answer', code + ' 1')
        self.assertEqual(other.inputs(), 'other')
        self.assertIn('read', self.m.control(self.key, '/plan', task))
        await other.worker
        await self.m.active[self.key].worker
        self.assertIn(
            '缺少操作证据', self.db.execute('SELECT answer FROM run_heads_view WHERE id=?', (task,)).fetchone()[0]
        )

    async def test_simple_chat(self):
        await self.submit(answer('hello'))
        self.assertEqual(len(self.requests), 1)
        self.assertEqual(self.one('SELECT count(*) FROM plans'), 0)

    async def test_run_inherits_evidence_only_from_its_continuation(self):
        await self.submit(calls(READ, ASK))
        source, evidence = self.db.execute(
            "SELECT run_id,id FROM operations WHERE name='read_file'"
        ).fetchone()
        step = dict(id='A', text='check a', evidence=evidence)
        await self.submit(calls(plan(0, step)), answer('unrelated'))
        self.assertEqual(self.one('SELECT count(*) FROM plans'), 0)
        self.script.extend([calls(plan(0, step)), answer('done')])
        self.m.control(self.key, '/answer', self.one('SELECT code FROM run_questions') + ' 1')
        resumed = self.m.active[self.key]
        await resumed.worker
        self.assertEqual(self.db.execute('SELECT run_id,inherited FROM plans').fetchall(), [(resumed.id, 0)])
        self.assertEqual(self.db.execute('SELECT resumed_from,status FROM runs WHERE id=?',
                                         (resumed.id,)).fetchone(), (source, 'COMPLETED'))
        self.assertIn('read_file', self.m.control(self.key, '/audit', source))
        self.assertNotIn('read_file', self.m.control(self.key, '/audit', resumed.id))

    async def test_exhausted_answer_is_not_queued_and_can_resume_after_top_up(self):
        from budget import Limits
        from services import LocalService
        self.agent.loop.limits = Limits(iterations=1)
        await self.submit(calls(ASK))
        uid = self.one('SELECT run_id FROM run_questions')
        s = LocalService(self.m, online=True)
        cursor = s.snapshot('main').cursor
        self.m.control(self.key, '/answer', self.one('SELECT code FROM run_questions') + ' 1')
        self.assertFalse(s.snapshot('main').pending_inputs)
        state = s.run('main', uid)
        self.assertEqual((state.status, state.reason), ('INTERRUPTED', 'BUDGET_LIMIT'))
        self.assertEqual(s.run_controls('main', uid)['blocked_reason'], 'BUDGET_LIMIT')
        self.assertIn((uid, 'INTERRUPTED'), [(e.run_id, e.state) for e in s.events_after('main', cursor)[1]])
        with self.assertRaisesRegex(ValueError, '额度不足'):
            s.resume_run('main', uid)
        self.script.append(answer('done'))
        new = s.resume_run('main', uid, extra={'iterations': 1})
        await self.m.active[self.key].worker
        self.assertEqual(s.run('main', new).status, 'COMPLETED')
