import asyncio
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from agent import AgentRequest, CLI, MessageSource, SessionManager
from assistant import Workspace, make_agent
from budget import DEFAULT_LIMITS, ContextBudget, Limits
from compaction import FIELDS, load_checkpoint, validate


def reply(content):
    return dict(finish_reason='stop', message=dict(content=content),
                usage=dict(prompt_tokens=80, completion_tokens=20))


class Compression(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.ws = Workspace(self.root)
        self.store = self.open_store()
        self.store.resolve(CLI)
        self.prompts = []
        self.requests = []

    def open_store(self):
        store = SessionManager(self.root/'sessions.db', self.ws)
        self.addCleanup(store.db.close)
        return store

    def seed(self, n=10):
        for i in range(n):
            self.store.save(CLI, 'main', f'记录{i}', 'a'*8000, delivered=True)

    async def summarize(self, messages, **opts):
        self.assertEqual(opts['tools'], [])
        self.prompts.append(json.loads(messages[1]['content']))
        state = dict.fromkeys(FIELDS, [])
        state['active_task'] = f'任务{len(self.prompts)}'
        state['constraints'] = ['先核对原文']
        return reply(json.dumps(state, ensure_ascii=False))

    async def respond(self, messages, **opts):
        self.requests.append(messages.copy())
        return reply('done')

    def agent(self, summary=None, model=None, limits=DEFAULT_LIMITS):
        return make_agent(self.store, self.ws, model or self.respond, limits=limits, trace=lambda _: None,
                          context=ContextBudget(28000), config_dir=self.root/'empty',
                          summary_model=summary or self.summarize)

    def latest(self):
        return load_checkpoint(self.store.db, self.store.scope(CLI), 'main')

    async def test_rolling_restart_and_reset(self):
        self.seed()
        result = await self.agent().process(AgentRequest('当前请求', CLI))
        self.assertEqual((result.usage.model_calls, result.usage.iterations, result.usage.total_tokens), (2,1,200))
        last, state = self.latest()
        self.assertGreater(last, 0)
        self.assertEqual(state['active_task'], '任务1')
        self.assertNotIn('当前请求', str(self.prompts))
        self.assertNotIn('记录0', str(self.requests))
        self.assertIn('记录9', str(self.requests))
        self.assertIn('任务1', str(self.requests))
        self.assertEqual(len(list(self.store.history(CLI, limit=-1))), 22)
        self.store = self.open_store()
        self.seed(6)
        await self.agent().process(AgentRequest('继续', CLI))
        self.assertEqual(self.prompts[1]['previous'], state)
        self.assertGreater(self.latest()[0], last)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM checkpoints').fetchone()[0], 2)
        self.store.reset(CLI)
        self.assertEqual(self.latest(), (0, {}))
        await self.agent().process(AgentRequest('新的问题', CLI))
        self.assertNotIn('任务2', str(self.requests[-1]))

    async def test_under_threshold_keeps_more_than_six_and_preview_is_readonly(self):
        self.seed(7)
        agent = self.agent()
        await agent.process(AgentRequest('继续', CLI))
        self.assertIn('记录0', str(self.requests))
        self.seed(4)
        await agent.build_context(AgentRequest('', CLI), 'main')
        self.assertEqual(self.prompts, [])

    async def test_idle_check_on_next_request(self):
        self.seed(7)
        with self.store.db:
            self.store.db.execute('UPDATE turns SET created_at=1')
        await self.agent().process(AgentRequest('继续', CLI))
        self.assertEqual(len(self.prompts), 1)

    async def test_invalid_twice_preserves_previous_checkpoint(self):
        self.seed()
        await self.agent().process(AgentRequest('q', CLI))
        old = self.latest()
        self.seed(5)
        attempts = []
        async def invalid(messages, **opts):
            attempts.append(1)
            return reply('{}')
        result = await self.agent(invalid).process(AgentRequest('继续', CLI))
        self.assertEqual(len(attempts), 2)
        self.assertEqual(self.latest(), old)
        self.assertEqual(result.content, 'done')
        self.assertIn('记录0', str(self.requests[-1]))

    async def test_pending_batch_protects_turn(self):
        self.store.save(CLI, 'main', 'pending', 'answer', [
            dict(role='assistant', tool_calls=[dict(id='x', function=dict(name='read_file', arguments='{}'))]),
            dict(role='tool', tool_call_id='x', content='unseen')])
        self.seed()
        await self.agent().process(AgentRequest('q', CLI))
        self.assertFalse(self.prompts)
        self.assertIn('unseen', str(self.requests))

    async def test_cancel_and_no_budget_leave_history_intact(self):
        self.seed()
        async def cancel(messages, **opts):
            raise asyncio.CancelledError()
        response = await self.agent(cancel).process(AgentRequest('q', CLI))
        self.assertEqual(response.stop_reason, 'cancelled')
        response = await self.agent(limits=Limits(tokens=100)).process(AgentRequest('q', CLI))
        self.assertEqual(response.usage.model_calls, 0)
        self.assertEqual(self.latest(), (0, {}))
        self.assertEqual(len(list(self.store.history(CLI, limit=-1))), 20)

    async def test_reset_during_generation_rejects_stale_commit(self):
        self.seed()
        async def reset(messages, **opts):
            self.store.reset(CLI)
            return await self.summarize(messages, **opts)
        result = await self.agent(reset).process(AgentRequest('q', CLI))
        self.assertEqual(result.stop_reason, 'error')
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM checkpoints').fetchone()[0], 0)
        self.assertEqual(self.requests, [])

    async def test_retrieve_and_scope(self):
        self.seed()
        async def search(messages, **opts):
            self.requests.append(messages.copy())
            i = len(self.requests)
            if i == 4:
                return reply('done')
            args = [dict(mode='list'), dict(mode='search',query='记录0'), dict(mode='expand',turn=1)][i-1]
            call = dict(id=str(i), function=dict(name='recall_history', arguments=json.dumps(args)))
            return dict(finish_reason='tool_calls', message=dict(tool_calls=[call]))
        result = await self.agent(model=search).process(AgentRequest('q', CLI))
        self.assertEqual(result.content, 'done')
        self.assertEqual(len(self.prompts), 1)
        self.assertIn('任务1', self.requests[1][-1]['content'])
        self.assertIn('记录0', self.requests[2][-1]['content'])
        self.assertIn('offset=3000', self.requests[3][-1]['content'])
        self.assertNotIn('记录0', str(self.requests[3][1:3]))
        self.requests.clear()
        await self.agent(model=search).process(AgentRequest('q', MessageSource('qq','other','room')))
        self.assertNotIn('记录0', str(self.requests))
        self.assertIn('工具失败', self.requests[-1][-1]['content'])

    async def test_hard_limit_omission_is_temporary_and_recoverable(self):
        self.seed(14)
        async def unavailable(messages, **opts):
            raise TimeoutError()
        async def ask(messages, **opts):
            self.requests.append(messages.copy())
            if len(self.requests) == 1:
                call = dict(id='lookup', function=dict(name='recall_history',
                            arguments=json.dumps(dict(mode='search', query='记录0'))))
                return dict(finish_reason='tool_calls', message=dict(tool_calls=[call]))
            return reply('done')
        result = await self.agent(unavailable, ask).process(AgentRequest('q', CLI))
        self.assertEqual(result.content, 'done')
        self.assertIn('临时缺口', str(self.requests[0]))
        self.assertIn('记录0', self.requests[1][-1]['content'])
        self.assertEqual(self.latest(), (0, {}))
        self.assertTrue(result.usage.incomplete)
        self.assertEqual(len(list(self.store.history(CLI, limit=-1))), 30)

    async def test_short_chinese_query_and_fts_rollback(self):
        self.seed()
        self.store.db.execute("""CREATE TRIGGER reject_checkpoint BEFORE INSERT ON checkpoints
            BEGIN SELECT RAISE(ABORT, 'simulated write failure'); END""")
        result = await self.agent().process(AgentRequest('q', CLI))
        self.assertEqual(result.stop_reason, 'error')
        self.assertEqual(self.latest(), (0, {}))
        self.assertEqual(len(list(self.store.history(CLI, limit=-1))), 20)
        self.store.db.execute('DROP TRIGGER reject_checkpoint')
        async def ask(messages, **opts):
            self.requests.append(messages.copy())
            if len(self.requests) == 1:
                call = dict(id='lookup', function=dict(name='recall_history',
                            arguments=json.dumps(dict(mode='search', query='记录'))))
                return dict(finish_reason='tool_calls', message=dict(tool_calls=[call]))
            return reply('done')
        await self.agent(model=ask).process(AgentRequest('q', CLI))
        self.assertIn('记录0', self.requests[1][-1]['content'])

    def test_invalid_fields(self):
        for value in [None, {}, dict.fromkeys(FIELDS, []), dict.fromkeys(FIELDS, 'bad')]:
            with self.assertRaises(ValueError):
                validate(json.dumps(value))
