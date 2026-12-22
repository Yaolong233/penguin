import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from agent import AgentRequest, CLI, MessageSource, SessionManager
from assistant import Workspace, make_agent
from budget import ContextBudget, Limits
from recall import ToolRecall, page


def call(name, **args):
    return dict(id='reused', type='function', function=dict(name=name, arguments=json.dumps(args)))


def exchanges(values):
    for value in values:
        yield dict(role='assistant', tool_calls=[call('read_file', path='a.md')])
        yield dict(role='tool', tool_call_id='reused', content=value)


def answer():
    return dict(finish_reason='stop', message=dict(content='ok'))


class RecallTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.ws = Workspace(self.root)
        self.store = self.open_store()
        self.store.resolve(CLI)
        self.original = 'start\n' + 'a'*3200 + '\nneedle=42\n' + 'b'*3200 + '\nend'
        self.values = [self.original] + ['protected-' + str(i) for i in range(5)]
        self.requests = []

    def open_store(self):
        store = SessionManager(self.root / 'data.db', self.ws)
        self.addCleanup(store.db.close)
        return store

    def seed(self, seen=True):
        self.store.save(CLI, 'main', 'q', 'a', exchanges(self.values), delivered=seen)

    def agent(self, model, window=3000):
        return make_agent(self.store, self.ws, model, context=ContextBudget(window),
                          config_dir=self.root / 'empty', trace=lambda _: None)

    async def capture(self, messages, **options):
        self.requests.append(messages.copy())
        return answer()

    async def test_recall_after_restart_and_deletion(self):
        path = self.root / 'a.md'
        path.write_text(('a'*100 + '\n')*20 + 'needle=42\n' + ('b'*100 + '\n')*20)
        responses = []
        async def read(messages, **options):
            responses.append(messages.copy())
            if len(responses) <= 6:
                return dict(finish_reason='tool_calls', message=dict(
                    tool_calls=[call('read_file', path='a.md', start=len(responses))]))
            return answer()
        result = await self.agent(read, 100000).process(AgentRequest('读取文件', CLI))
        self.assertEqual(result.usage.tool_calls, 6)
        self.assertNotIn('已收起', str(responses))
        path.unlink()
        self.store = self.open_store()

        async def restore(messages, **options):
            self.requests.append(messages.copy())
            if len(self.requests) == 1:
                results = [m for m in messages if m['role'] == 'tool']
                self.assertEqual(len(results), 6)
                self.assertNotIn('needle', results[0]['content'])
                self.assertTrue(all('needle' in m['content'] for m in results[1:]))
                ref = re.search(r'id="([^"]+)"', results[0]['content'])[1]
                return dict(finish_reason='tool_calls', message=dict(
                    tool_calls=[call('recall_tool_result', id=ref, query='NEEDLE')]))
            self.assertIn('needle=42', messages[-1]['content'])
            return answer()

        with patch.object(self.ws, 'read_file', side_effect=AssertionError('reran tool')) as read:
            result = await self.agent(restore, 9000).process(AgentRequest('找回', CLI))
        read.assert_not_called()
        self.assertEqual(result.content, 'ok')
        self.assertEqual(len(self.requests), 2)
        self.assertIn('needle=42', self.store.recent(CLI, full=True)[2]['content'])

    async def test_normal_pressure_and_quoted_history(self):
        self.seed()
        await self.agent(self.capture, 100000).process(AgentRequest('q', CLI))
        self.assertEqual(self.requests[0][3]['content'], self.original)
        agent = self.agent(self.capture)
        agent.builder.quote_history = True
        await agent.process(AgentRequest('q', CLI))
        data = json.loads(self.requests[-1][-1]['content'].splitlines()[1])
        self.assertIn('recall_tool_result', data['历史'][2]['content'])
        self.assertNotIn('needle', str(data))

    async def test_stop_as_soon_as_pressure_clears(self):
        self.values.insert(0, 'oldest' * 2000)
        self.seed()
        result = await self.agent(self.capture, 6500).process(AgentRequest('q', CLI))
        self.assertEqual(result.content, 'ok')
        tools = [m for m in self.requests[0] if m['role'] == 'tool']
        self.assertIn('已收起', tools[0]['content'])
        self.assertEqual(tools[1]['content'], self.original)

    async def test_cross_threshold_during_turn_keeps_previous_request_intact(self):
        self.seed()
        async def model(messages, **options):
            self.requests.append(messages.copy())
            if len(self.requests) == 1:
                return dict(finish_reason='tool_calls', message=dict(tool_calls=[call('read_file', path='x')]))
            return answer()
        with patch.object(self.ws, 'read_file', return_value='new' * 2400):
            await self.agent(model, 6000).process(AgentRequest('q', CLI))
        self.assertEqual(self.requests[0][3]['content'], self.original)
        self.assertIn('已收起', self.requests[1][3]['content'])
        self.assertEqual(self.requests[1][-1]['content'], 'new' * 2400)

    async def test_failed_summary_does_not_mark_unread_result_delivered(self):
        async def model(messages, **options):
            if options['tools']:
                return dict(finish_reason='tool_calls', message=dict(tool_calls=[call('find_files')]))
            raise TimeoutError()
        agent = make_agent(self.store, self.ws, model, limits=Limits(iterations=1),
                           trace=lambda _: None, config_dir=self.root / 'empty')
        result = await agent.process(AgentRequest('q', CLI))
        self.assertEqual(result.stop_reason, 'budget_exhausted')
        self.assertEqual(self.store.db.execute('SELECT delivered FROM turns').fetchone()[0], 0)

    async def test_preview_hook_and_small_results(self):
        self.values.insert(0, 'tiny')
        self.seed()
        agent = make_agent(self.store, self.ws, self.capture, context=ContextBudget(3000),
                           trace=lambda _: None, config_dir=self.root / 'empty',
                           previews={'read_file': lambda text: 'custom-preview'})
        await agent.process(AgentRequest('q', CLI))
        results = [m['content'] for m in self.requests[0] if m['role'] == 'tool']
        self.assertEqual(results[0], 'tiny')
        self.assertIn('custom-preview', results[1])

    async def test_unseen_then_accepted(self):
        self.seed(False)
        await self.agent(self.capture).process(AgentRequest('q', CLI))
        self.assertEqual(self.requests[0][3]['content'], self.original)
        await self.agent(self.capture).process(AgentRequest('q', CLI))
        self.assertIn('已收起', self.requests[1][3]['content'])

    async def test_reference_scope_and_reset(self):
        self.seed()
        key = self.store.db.execute('SELECT result_key FROM turns').fetchone()[0]
        self.assertEqual(self.store.lookup_result(CLI, 'main', key, 1), self.original)
        self.assertEqual(self.store.lookup_result(CLI, 'main', key, 3), self.values[1])
        self.store.create(CLI, 'other')
        for src, name, index in [(CLI, 'other', 1), (MessageSource('qq','u','x'), 'main', 1),
                                 (CLI, 'main', 0), (CLI, 'main', -1)]:
            with self.assertRaises(ValueError):
                self.store.lookup_result(src, name, key, index)
        self.store.switch(CLI, 'main')
        self.store.reset(CLI)
        with self.assertRaises(ValueError):
            self.store.lookup_result(CLI, 'main', key, 1)

    def test_ranges_search_and_paging(self):
        self.assertEqual(page('abc'), 'abc')
        self.assertEqual(page(self.original, start_line=3, end_line=3), 'needle=42\n')
        self.assertEqual(page(self.original, query='NEEDLE'), '3| needle=42\n')
        self.assertIn('offset=4000', page(self.original))
        self.assertEqual(page(self.original, offset=4000), self.original[4000:])
        for args in [dict(start_line=0), dict(query=''), dict(offset=-1), dict(end_line=True)]:
            with self.assertRaises(ValueError):
                page(self.original, **args)

    def test_recall_shrinks_pages_to_fit_and_rejects_bad_args(self):
        recall = ToolRecall(lambda key, i: self.original)
        def read(value):
            return recall.read(json.dumps(value), [], [], 500, 1, "call")
        output = read({'id': 'ref:1'})
        self.assertLess(len(output), 1500)
        self.assertIn('offset=', output)
        for args in [None, [], {}, {'id':'ref:-1'}, {'id':'ref:1', 'size':12345}]:
            self.assertTrue(read(args).startswith('工具失败'))
