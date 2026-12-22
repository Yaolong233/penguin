import asyncio
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from agent import AgentRequest, CLI, SessionManager
from assistant import Workspace, make_agent
from loop_guard import ToolPolicy
from tasks import TaskManager
from tool_registry import Tool, ToolRegistry, load_plugins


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
            self.assertEqual(self.requests[0][1], {'find_files'})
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
            self.assertEqual(len(self.calls), len(allow))
        manager = TaskManager(agent, lambda *_: None)
        self.addAsyncCleanup(manager.close)
        key = manager.key(CLI)
        task = manager.background(key, '后台').split()[-1]
        await asyncio.wait_for(manager.jobs[task].worker, 2)
        self.assertNotIn('send', self.requests[-1][1])
        self.assertEqual(self.results(), ['工具失败：工具未开放。'])
        self.assertEqual(self.calls, ['sent'])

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
        await manager.active[key].worker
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
