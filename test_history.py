import asyncio
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from agent import AgentRequest, CLI, MessageSource, SessionManager
from assistant import Workspace, make_agent, show_history
from budget import Limits


def batch():
    calls = [dict(id=str(i), type='function', function=dict(
        name='read_file', arguments=json.dumps({'path': name})))
        for i, name in enumerate(['a.md', 'missing.md'])]
    return dict(finish_reason='tool_calls', message=dict(
        content='检查文件', reasoning_content='transient-marker', tool_calls=calls))


class HistoryTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.ws = Workspace(self.root)
        (self.root / 'a.md').write_text('文件内容')
        self.config = self.root / 'settings'
        self.config.mkdir()
        (self.config / 'USER.md').write_text('profile-marker')
        self.store = self.open_store()
        self.requests = []

    def open_store(self):
        store = SessionManager(self.root / 'test.db', self.ws)
        self.addCleanup(store.db.close)
        return store

    def agent(self, model, **limits):
        return make_agent(self.store, self.ws, model, Limits(**limits),
                          trace=lambda _: None, config_dir=self.config)

    async def model(self, messages, **options):
        self.requests.append(messages.copy())
        if len(self.requests) <= 2 and options['tools']:
            return batch()
        return dict(finish_reason='stop', message=dict(content='done'))

    async def test_reopen_and_replay_without_reexecuting(self):
        result = await self.agent(self.model).process(AgentRequest('检查', CLI))
        self.assertEqual(result.usage.tool_calls, 4)
        self.store.db.close()
        self.store = self.open_store()
        rows = self.store.recent(CLI, full=True)
        self.assertEqual([m['role'] for m in rows],
                         ['user'] + ['assistant', 'tool', 'tool'] * 2 + ['assistant'])
        self.assertEqual(rows[0]['content'], '检查')
        self.assertEqual(rows[1]['tool_calls'], batch()['message']['tool_calls'])
        self.assertEqual(rows[1]['content'], '检查文件')
        self.assertEqual(rows[2]['tool_call_id'], '0')
        self.assertIn('文件内容', rows[2]['content'])
        self.assertIn('工具失败', rows[3]['content'])
        raw = self.store.db.execute('SELECT exchanges FROM turns').fetchone()[0]
        for marker in ('transient-marker', 'profile-marker', '当前轮背景', 'reasoning_content'):
            self.assertNotIn(marker, raw)
        with patch('tool_registry.ToolRegistry.dispatch') as execute:
            await self.agent(self.model).process(AgentRequest('继续', CLI))
            execute.assert_not_called()
        self.assertEqual(self.requests[-1][1:-1], rows)
        self.assertEqual(len(self.store.db.execute('SELECT * FROM turns').fetchall()), 2)
        self.assertEqual(self.store.db.execute('SELECT exchanges FROM turns ORDER BY rowid DESC').fetchone()[0], '[]')

    async def test_skipped_calls_and_finalization(self):
        result = await self.agent(self.model, tools=1).process(AgentRequest('检查', CLI))
        self.assertEqual(result.stop_reason, 'budget_exhausted')
        rows = self.store.recent(CLI, full=True)
        self.assertEqual(rows[3]['tool_call_id'], '1')
        self.assertIn('未执行', rows[3]['content'])
        self.assertEqual(rows[-1]['content'], result.content)
        self.assertNotIn('工具已停用', str(rows))
        self.assertNotIn('[执行预算]', str(rows))

    async def test_history_views_scope_and_reset(self):
        await self.agent(self.model).process(AgentRequest('检查', CLI))
        for i in range(6):
            self.store.save(CLI, 'main', str(i), 'ok')
        self.assertEqual(len(self.store.recent(CLI, full=True)), 12)
        with patch('assistant.show') as display:
            show_history(self.store, '')
            self.assertNotIn('文件内容', str(display.call_args_list))
            show_history(self.store, '--full')
            self.assertIn('文件内容', str(display.call_args_list))
            self.assertIn('read_file', str(display.call_args_list))
        self.assertEqual(self.store.recent(MessageSource('qq', 'x', 'y'), full=True), [])
        self.store.reset(CLI)
        self.assertEqual(list(self.open_store().history(CLI, full=True, limit=-1)), [])
        self.assertEqual(self.store.db.execute('SELECT count(*) FROM turns').fetchone()[0], 7)

    async def test_interrupted_batch_not_committed(self):
        for error in (OSError('failed'), asyncio.CancelledError()):
            with patch('tool_registry.ToolRegistry.dispatch', side_effect=['ok', error]):
                result = await self.agent(self.model).process(AgentRequest('检查', CLI))
                self.assertIn(result.stop_reason, ('error', 'cancelled'))
                self.assertEqual(self.store.recent(CLI, full=True), [])

    async def test_unpaired_exchange_rejected(self):
        name = self.store.resolve(CLI)
        with self.assertRaises(ValueError):
            self.store.save(CLI, name, 'q', 'a', [dict(role='assistant', **batch()['message'])])
        self.assertEqual(self.store.recent(CLI, full=True), [])

    async def test_deepseek_history_is_quoted(self):
        await self.agent(self.model).process(AgentRequest('检查', CLI))
        with patch.dict(os.environ, ASSISTANT_MODEL='deepseek-flash'):
            agent = make_agent(self.store, self.ws, config_dir=self.config)
            preview = await agent.build_context(AgentRequest('继续', CLI), 'main')
        self.assertEqual([m['role'] for m in preview.messages], ['system', 'user'])
        data = json.loads(preview.messages[-1]['content'].splitlines()[1])
        self.assertEqual(data['历史'], self.store.recent(CLI, full=True))
