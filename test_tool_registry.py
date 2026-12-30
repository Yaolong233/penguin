import asyncio
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from agent import AgentRequest, CLI, SessionManager
from assistant import Workspace, make_agent
from loop_guard import ToolPolicy
from tasks import TaskManager
from tool_registry import Tool, ToolResult, ToolRegistry, load_plugins


class RegistryTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.ws = Workspace(self.root)
        self.store = SessionManager(':memory:', self.ws)
        self.addCleanup(self.store.db.close)
        self.calls = []
        self.requests = []

    def agent(self, *calls, **opts):
        async def model(messages, **kwargs):
            self.requests.append((messages.copy(), {t['function']['name'] for t in kwargs['tools']}))
            if messages[-1]['role'] == 'tool':
                return dict(finish_reason='stop', message=dict(content='完成'))
            batch = [
                dict(id=str(i), type='function', function=dict(name=n, arguments=a))
                for i, (n, a) in enumerate(calls)
            ]
            return dict(finish_reason='tool_calls', message=dict(tool_calls=batch))

        return make_agent(self.store, self.ws, model, trace=lambda _: None, config_dir=self.root, **opts)

    def results(self):
        return [m['content'] for m in self.requests[-1][0] if m['role'] == 'tool']

    async def test_explicit_outcomes_override_text_and_legacy_strings_still_work(self):
        def response(n):
            return [
                ToolResult('工具失败案例汇总'),
                ToolResult('service unavailable', failed=True),
                '工具失败：旧插件',
            ][n]

        tool = Tool(
            'response', 'mock', response, {'n': 'integer'}, ('n',), policy=ToolPolicy(side_effect=False)
        )
        agent = self.agent(
            ('response', '{"n":0}'), ('response', '{"n":1}'), ('response', '{"n":2}'), extra_tools=[tool]
        )
        manager = TaskManager(agent, lambda *_: None)
        self.addAsyncCleanup(manager.close)
        key = manager.key(CLI)
        manager.submit(key, 'test')
        await manager.active[key].worker
        rows = manager.db.execute('SELECT state,result FROM task_ops ORDER BY rowid').fetchall()
        self.assertEqual(
            rows,
            [
                ('SUCCEEDED', '工具失败案例汇总'),
                ('FAILED', 'service unavailable'),
                ('FAILED', '工具失败：旧插件'),
            ],
        )
        self.assertEqual(self.results(), [text for _, text in rows])

    async def test_real_plugin_and_strict_parameters(self):
        path = Path(__file__).resolve().with_name('date_tools.py')
        agent = self.agent(
            *[
                ('shift_date', v)
                for v in (
                    '{"start":"2024-02-28","days":1}',
                    '{"days":1}',
                    '{"start":"2024-01-01","days":true}',
                    '{"start":"2024-01-01","days":1,"extra":0}',
                    '{"start":"2024-01-01","days":1,"days":2}',
                )
            ],
            extra_tools=load_plugins([path]),
        )
        await agent.process(AgentRequest('日期', CLI))
        self.assertIn('shift_date', self.requests[0][1])
        self.assertEqual(self.results()[0], '2024-02-29 星期四')
        self.assertEqual(len(self.results()), 5)
        self.assertTrue(all(r.startswith('工具失败') for r in self.results()[1:]))
        self.assertIn('days (integer) 必填', agent.loop.execute.describe('shift_date'))

    async def test_hidden_history_and_file_tools_cannot_be_called(self):
        with patch.object(self.ws, 'read_file') as read, patch('recall.ToolRecall.read') as recall:
            agent = self.agent(
                ('read_file', '{"path":"secret.md"}'),
                ('recall_history', '{"mode":"list"}'),
                ('recall_tool_result', '{"id":"example"}'),
                ('missing', '{}'),
                disabled=['read_file', 'recall_tool_result', 'recall_history'],
            )
            await agent.process(AgentRequest('试试', CLI))
            self.assertEqual(self.requests[0][1], {'find_files', 'load_skill'})
            self.assertEqual(self.results(), ['工具失败：工具未开放。'] * 4)
            read.assert_not_called()
            recall.assert_not_called()

    async def test_effect_requires_grant_and_is_never_available_in_background(self):
        async def send():
            self.calls.append('sent')
            return 'ok'

        tool = Tool('send', 'test', send, {})
        for allow in ([], ['send']):
            agent = self.agent(('send', '{}'), extra_tools=[tool], allow_effects=allow)
            await agent.process(AgentRequest('前台', CLI))
            self.assertEqual('send' in self.requests[-1][1], bool(allow))
            self.assertEqual(self.calls, [])  # No interactive approval channel.
        manager = TaskManager(agent, lambda *_: None)
        self.addAsyncCleanup(manager.close)
        key = manager.key(CLI)
        task = manager.background(key, '后台').split()[-1]
        await asyncio.wait_for(manager.jobs[task].worker, 2)
        self.assertNotIn('send', self.requests[-1][1])
        self.assertEqual(self.results(), ['工具失败：工具未开放。'])
        self.assertEqual(self.calls, [])

    async def test_effect_error_stops_batch_and_blocks_retry(self):
        def send():
            self.calls.append(1)
            raise OSError('private')

        tool = Tool('send', 'test', send, {}, policy=ToolPolicy(side_effect=True, safe_retry=True))
        agent = self.agent(('send', '{}'), ('send', '{}'), extra_tools=[tool], allow_effects=['send'])
        manager = TaskManager(agent, lambda *_: None)
        self.addAsyncCleanup(manager.close)
        key = manager.key(CLI)
        manager.submit(key, 'send')
        code = await self.pending(manager, key)
        manager.control(key, '/approve', code)
        await asyncio.wait_for(manager.active[key].worker, 2)
        self.assertEqual(self.calls, [1])
        self.assertIn('UNKNOWN', manager.status(key))
        with self.assertRaisesRegex(ValueError, '未知'):
            manager.resume(key)

    def test_registration_errors(self):
        tool = Tool('ping', 'test', lambda: 'ok', {})
        with self.assertRaises(ValueError):
            ToolRegistry([tool, tool])
        with self.assertRaises(ValueError):
            ToolRegistry([tool], disabled=['typo'])
        with self.assertRaises(ValueError):
            Tool('bad', 'test', lambda x: 'ok', {})
        with self.assertRaises(ValueError):
            list(load_plugins(['date_tools.py']))
        path = self.root / 'bad.py'
        path.write_text('TOOLS = [1]')
        with self.assertRaises(ValueError):
            list(load_plugins([path]))

    async def test_plugin_exception_redacted_and_batch_continues(self):
        def broken():
            raise RuntimeError('private')

        agent = self.agent(
            ('broken', '{}'),
            ('find_files', '{}'),
            extra_tools=[Tool('broken', 'test', broken, {}, policy=ToolPolicy())],
        )
        await agent.process(AgentRequest('test', CLI))
        first, second = self.results()
        self.assertIn('工具失败', first)
        self.assertNotIn('private', first)
        self.assertNotIn('工具失败', second)

    async def pending(self, manager, key):
        async def wait():
            while key in manager.active:
                review = manager.active[key].review
                if review and not review.response.done():
                    return review.code
                await asyncio.sleep(0)
            self.fail('任务结束前未请求审批')

        return await asyncio.wait_for(wait(), 2)

    def launch(self, *args):
        def send(text):
            self.calls.append(text)
            return 'ok'

        tool = Tool('send', 'mock', send, {'text': 'string'}, ('text',))
        agent = self.agent(*[('send', v) for v in args], extra_tools=[tool], allow_effects=['send'])
        self.events = []
        manager = TaskManager(agent, lambda _, text: self.events.append(text))
        self.addAsyncCleanup(manager.close)
        key = manager.key(CLI)
        manager.submit(key, 'test')
        return manager, key, manager.active[key].worker

    async def test_approval_is_scoped_single_use_and_each_call_requires_review(self):
        m, key, worker = self.launch('{"text":"first"}', '{"text":"second"}')
        code = await self.pending(m, key)
        self.assertEqual(self.calls, [])
        self.assertIn('first', m.control(key, '/approvals'))
        self.assertIn('WAITING_APPROVAL', m.status(key))
        other = (CLI, self.store.create(CLI, 'other'))
        for scope, token in [(other, code), (key, ''), (key, 'xxx')]:
            with self.assertRaises(ValueError):
                m.control(scope, '/approve', token)
        m.control(key, '/approve', code)
        with self.assertRaises(ValueError):
            m.control(key, '/approve', code)
        second = await self.pending(m, key)
        self.assertNotEqual(code, second)
        self.assertIn('second', m.control(key, '/approvals'))
        with self.assertRaises(ValueError):
            m.control(key, '/approve', code)
        m.control(key, '/deny', second)
        await asyncio.wait_for(worker, 2)
        self.assertEqual(self.calls, ['first'])
        audit = m.control(key, '/audit')
        self.assertIn('APPROVED · SUCCEEDED', audit)
        self.assertIn('REJECTED · SKIPPED', audit)
        self.assertNotIn('first', audit)
        self.assertNotIn(code, m.control(other, '/audit'))
        self.assertNotIn(code, str(self.requests))

    async def test_approval_does_not_survive_changed_intent_or_stop(self):
        for change in (
            "UPDATE tool_decisions SET code='different'",
            "UPDATE operations SET args='{}'",
            "UPDATE operations SET state='UNKNOWN'",
            "UPDATE tasks SET version=version+1",
            "UPDATE runs SET version=version+1",
            "UPDATE governance SET epoch=epoch+2",
            "UPDATE tool_decisions SET decision='REJECTED'",
        ):
            m, key, worker = self.launch('{"text":"original"}')
            code = await self.pending(m, key)
            m.control(key, '/approve', code)
            with m.db:
                m.db.execute(change)
            await asyncio.wait_for(worker, 2)
            self.assertEqual(self.calls, [], change)

    async def test_reject_blocks_remaining_sensitive_batch(self):
        m, key, worker = self.launch('{"text":"a"}', '{"text":"b"}')
        m.control(key, '/deny', await self.pending(m, key))
        await asyncio.wait_for(worker, 2)
        self.assertFalse(self.calls)
        self.assertIn('BLOCKED', m.control(key, '/audit'))

    async def test_cancel_during_review_never_starts_tool(self):
        m, key, worker = self.launch('{"text":"a"}')
        code = await self.pending(m, key)
        m.control(key, '/pause')
        await asyncio.wait_for(worker, 2)
        self.assertIn('CANCELLED · CANCELLED', m.control(key, '/audit'))
        self.assertNotIn('UNKNOWN', m.status(key))
        m.control(key, '/continue')
        new = await self.pending(m, key)
        self.assertNotEqual(code, new)
        with self.assertRaises(ValueError):
            m.control(key, '/approve', code)
        worker = m.active[key].worker
        m.control(key, '/stop')
        await asyncio.wait_for(worker, 2)
        self.assertFalse(self.calls)

    async def test_expiry_and_oversize_fail_closed(self):
        with patch('approvals.TIMEOUT', 0.02):
            m, key, worker = self.launch('{"text":"' + ('x' * 2100) + '"}', '{}', '{"text":"ok"}')
            await asyncio.wait_for(worker, 2)
        audit = m.control(key, '/audit')
        for state in ('OVERSIZE', 'INVALID', 'EXPIRED'):
            self.assertIn(state, audit)
        self.assertFalse(self.calls)

    async def test_steering_invalidates_even_just_approved_call(self):
        m, key, worker = self.launch('{"text":"old"}')
        m.control(key, '/approve', await self.pending(m, key))
        m.control(key, '/steer', 'change')
        await asyncio.sleep(0.02)
        self.assertFalse(self.calls)
        self.assertIn('SUPERSEDED', m.control(key, '/audit'))
        if not worker.done():
            m.control(key, '/stop')
        await asyncio.wait_for(worker, 2)

    async def test_sensitive_read_requires_approval(self):
        (self.root / 'a.md').write_text('abc')
        agent = self.agent(('read_file', '{"path":"a.md"}'), require_approval=['read_file'])
        m = TaskManager(agent, lambda *_: None)
        self.addAsyncCleanup(m.close)
        key = m.key(CLI)
        m.submit(key, 'read')
        code = await self.pending(m, key)
        m.control(key, '/approve', code)
        await asyncio.wait_for(m.active[key].worker, 2)
        self.assertIn('abc', self.results()[0])
        job = m.background(key, 'read').split()[-1]
        await asyncio.wait_for(m.jobs[job].worker, 2)
        self.assertNotIn('read_file', self.requests[-1][1])
        self.assertIn('DENIED', m.control(key, '/audit', job))

    async def test_new_run_cannot_reassign_or_finish_a_previous_operation(self):
        import sqlite3
        import approvals

        m, key, worker = self.launch('{"text":"original"}')
        await self.pending(m, key)
        previous = m.active[key]
        op = m.db.execute('SELECT id FROM operations WHERE run_id=?', (previous.id,)).fetchone()[0]
        m.control(key, '/pause')
        await worker
        m.control(key, '/continue')
        code = await self.pending(m, key)
        current = m.active[key]
        with self.assertRaises(sqlite3.IntegrityError), m.db:
            m.db.execute('UPDATE operations SET run_id=? WHERE id=?', (current.id, op))
        with self.assertRaises(ValueError):
            current.record(op, 'SUCCEEDED', 'forged')
        approvals.record(current, op, 'APPROVED', code)
        self.assertEqual(m.db.execute("""SELECT o.state,d.decision FROM operations o
            JOIN tool_decisions d ON d.op=o.id WHERE o.id=?""", (op,)).fetchone(), ('CANCELLED', 'CANCELLED'))
        m.control(key, '/deny', code)
        await current.worker
        self.assertFalse(self.calls)
