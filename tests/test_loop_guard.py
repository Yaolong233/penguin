import asyncio
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory
import unittest

from agent import AgentRequest, CLI, SessionManager
from assistant import Workspace, make_agent
from budget import Limits
from loop_guard import LoopGuard, ToolPolicy, Polling, Progress


def tool(name='read_file', **args):
    return dict(id='id', function=dict(name=name, arguments=json.dumps(args)))


def batch(*calls):
    return dict(finish_reason='tool_calls', message=dict(
        tool_calls=[dict(c, id=str(i)) for i, c in enumerate(calls)]))


def answer():
    return dict(finish_reason='stop', message=dict(content='完成'))


class Patterns(unittest.TestCase):
    def setUp(self):
        self.g = LoopGuard()

    def step(self, iteration, path='a.md', text='content', failed=False):
        self.g.begin_round(iteration)
        c, refusal = self.g.before_call('read_file', json.dumps(dict(path=path)))
        if refusal:
            return json.loads(refusal)['reason']
        return self.g.after_call(c, text, failed)

    def test_streak_and_probe(self):
        for i in range(1, 5):
            warning = self.step(i)
            self.assertEqual(bool(warning), i == 3)
        for i in range(5, 8):
            self.assertEqual(self.step(i), 'identical_call')
            self.assertFalse(self.g.end_round())
        self.assertFalse(self.step(8, text='updated'))
        self.assertFalse(self.g.end_round())
        self.assertFalse(self.g.blocked)
        self.assertIsNone(self.g.observing)

    def test_failure_warning_then_block(self):
        for i in range(1, 5):
            self.assertEqual(bool(self.step(i, failed=True)), i == 2)
        self.assertEqual(self.step(5, failed=True), 'repeated_failure')

    def test_cycles(self):
        for period in range(2, 5):
            self.g = LoopGuard()
            for i in range(4 * period):
                result = self.step(i+1, str(i % period), text=str(i % period))
                self.assertEqual(bool(result), i == period * 3 - 1)
            self.assertEqual(self.step(4 * period + 1, '0'), 'cycle')

    def test_new_content_and_history_limit(self):
        for i in range(60):
            self.assertFalse(self.step(i+1, text=str(i)))
        self.assertEqual(len(self.g.history), 32)
        for i in range(1, 5):
            self.assertEqual(bool(self.step(60+i, str(i))), i == 4)
        self.assertFalse(self.step(65, '1'))
        self.assertFalse(self.g.blocked)

    def test_normalization(self):
        c, _ = self.g.before_call('read_file', '{"path":"./a.md"}')
        d, _ = self.g.before_call('read_file', '{"start":1, "path":"a.md"}')
        self.assertEqual(c.key, d.key)
        g = LoopGuard({'clock':ToolPolicy(warn=2, block=3, normalize_arguments=lambda a:a['key'],
                                          normalize_result=lambda r:r.split()[0])})
        for i in range(3):
            c, block = g.before_call('clock', json.dumps(dict(key='test', extra=i)))
            if i == 2:
                self.assertTrue(block)
            else:
                self.assertEqual(bool(g.after_call(c, f'error {i}', False)), i == 1)

    def test_related_resources_only(self):
        self.g = LoopGuard({'write':ToolPolicy(side_effect=True,
                            changed_resources=lambda a, text: ['file:' + a['path']])})
        for i in range(1,6):
            self.step(i)
        for path in ('b.md', 'a.md'):
            c, _ = self.g.before_call('write', json.dumps(dict(path=path)))
            self.g.after_call(c, 'ok', False)
            self.assertEqual(bool(self.g.blocked), path == 'b.md')
        self.assertFalse(self.step(6))

    def test_poll_backoff_exemption_and_deadline(self):
        now = 0
        self.g = LoopGuard({'job':ToolPolicy(polling=Polling(2, 4, 13))}, clock=lambda: now)
        for i in range(1,6):
            self.step(i)
        for i, (text, expected) in enumerate([('a',0), ('a',2), ('a',4), ('b',4), ('b',2)]):
            self.g.begin_round(6+i)
            c, block = self.g.before_call('job','{}')
            self.assertIsNone(block)
            self.assertEqual(self.g.poll_delay(c), expected)
            now += expected
            self.g.after_call(c, text, False)
            self.assertFalse(self.g.end_round())
        self.assertEqual(self.g.rounds, 0)
        self.assertIsNone(self.g.poll_delay(c))

    def test_unknown_cap_and_probe_failure(self):
        for i in range(1,6):
            self.step(i)
        for i in range(6,12):
            self.step(i, str(i), '没有匹配的文件。')
            self.assertEqual(self.g.end_round(), i == 11)
        self.assertEqual(self.g.stalls, 0)
        self.assertFalse(self.step(12))
        self.assertEqual(self.step(13), 'identical_call')

    def test_mixed_batch_progress_resets_observation(self):
        for i in range(1,6):
            self.step(i)
        self.step(6)
        c, _ = self.g.before_call('plugin', '{}')
        self.g.after_call(c, 'new', False)
        self.assertFalse(self.g.end_round())
        self.assertIsNone(self.g.observing)
        self.assertTrue(self.g.blocked)

    def test_progress_override_and_invalid_policy(self):
        g = LoopGuard({'status':ToolPolicy(progress=lambda *args: Progress.UNKNOWN)})
        c, _ = g.before_call('status', '{}')
        g.after_call(c, 'changed', False)
        self.assertEqual(g.outcomes, [Progress.UNKNOWN])
        with self.assertRaises(ValueError):
            ToolPolicy(warn=5, block=4)
        with self.assertRaises(ValueError):
            Polling(5, 2, 10)


class Integration(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.ws = Workspace(self.root)
        self.store = SessionManager(self.root/'db', self.ws)
        self.addCleanup(self.store.db.close)
        self.req = AgentRequest('执行', CLI)
        self.calls = []
        self.read = tool(path='a.md')

    def agent(self, model, **options):
        return make_agent(self.store, self.ws, model, trace=lambda _:None,
                          config_dir=self.root/'empty', **options)

    def results(self):
        return [r['content'] for r in self.store.recent(CLI, full=True) if r['role']=='tool']

    async def test_block_and_summary(self):
        async def repeat(messages, **options):
            self.calls.append(messages.copy())
            return batch(self.read) if options['tools'] else answer()
        agent = self.agent(repeat)
        for _ in range(2):
            self.calls.clear()
            response = await agent.process(self.req)
            self.assertEqual(response.stop_reason, 'loop_guard')
            self.assertEqual(response.usage.iterations, 8)
            self.assertEqual(response.usage.tool_calls, 5)
            self.assertEqual(response.usage.model_calls, 9)
            self.assertIn('完成', response.content)
            self.assertIn('循环提醒', self.calls[2][-1]['content'])
            self.assertEqual(sum('[运行时提醒]' in str(m) for m in self.calls), 1)
            block = json.loads(self.calls[5][-2]['content'])
            self.assertFalse(block['executed'])
            self.assertEqual(block['reason'], 'repeated_failure')
            self.assertNotIn('循环提醒', str(self.results()))
            self.assertNotIn('suggestions', str(self.results()))

    async def test_same_turn_dedup_recall_and_saved_ref(self):
        text = 'z'*600
        (self.root/'a.md').write_text(text)
        async def model(messages, **options):
            self.calls.append(messages.copy())
            if len(self.calls) == 1:
                return batch(self.read, self.read)
            if len(self.calls) == 2:
                self.assertNotIn(text, messages[-1]['content'])
                self.ref = re.search('id="([^"]+)"', messages[-1]['content'])[1]
                return batch(tool('recall_tool_result', id=self.ref))
            self.assertIn(text, messages[-1]['content'])
            return answer()
        response = await self.agent(model).process(self.req)
        self.assertEqual(response.usage.tool_calls, 3)
        self.assertEqual(len(self.results()), 3)
        self.assertTrue(all(text in r for r in self.results()))
        key, i = self.ref.split(':')
        self.assertIn(text, self.store.lookup_result(CLI, 'main', key, int(i)))
        self.store.reset(CLI)
        with self.assertRaises(ValueError):
            self.store.lookup_result(CLI, 'main', key, int(i))

    async def test_dedup_requires_raw_equality_without_side_effects(self):
        for side_effect, prefix in [(False,'version'), (True,'same')]:
            self.calls.clear()
            async def model(messages, **options):
                self.calls.append(messages.copy())
                return batch(self.read, self.read) if len(self.calls)==1 else answer()
            policy = ToolPolicy(side_effect=side_effect, normalize_result=lambda _: 'stable')
            agent = self.agent(model, policies={'read_file':policy})
            results = iter(['z'*512+prefix, 'z'*512+('changed' if not side_effect else prefix)])
            agent.loop.execute = lambda *_, results=results: next(results)
            await agent.process(self.req)
            self.assertIn('z'*512, self.calls[-1][-1]['content'])

    async def test_budget_precedes_poll_wait(self):
        async def model(messages, **options):
            return batch(self.read, self.read) if options['tools'] else answer()
        agent = self.agent(model, policies={'read_file':ToolPolicy(polling=Polling(10,10,100))},
                           limits=Limits(seconds=2))
        response = await agent.process(self.req)
        self.assertEqual(response.stop_reason, 'budget_exhausted')
        self.assertEqual(response.usage.tool_calls, 1)
        self.assertIn('未执行', self.results()[-1])

    async def test_progress_in_batch_after_block(self):
        (self.root/'b.md').write_text('新的有效内容')
        async def model(messages, **options):
            self.calls.append(messages.copy())
            if len(self.calls) < 5:
                return batch(self.read)
            if len(self.calls) == 5:
                return batch(self.read, tool(path='b.md'))
            self.assertIn('新的有效内容', messages[-1]['content'])
            return answer()
        response = await self.agent(model).process(self.req)
        self.assertEqual(response.stop_reason, 'completed')
        self.assertEqual(response.usage.tool_calls, 5)
        self.assertEqual(len(self.results()), 6)

    async def test_poll_cancel_during_backoff(self):
        waiting = asyncio.Event()
        async def model(messages, **options):
            if any(m['role'] == 'tool' for m in messages):
                waiting.set()
            return batch(self.read)
        agent = self.agent(model, policies={'read_file':ToolPolicy(polling=Polling(10,10,100))})
        task = asyncio.create_task(agent.process(self.req))
        await asyncio.wait_for(waiting.wait(), 2)
        task.cancel()
        result = await asyncio.wait_for(task, 2)
        self.assertEqual(result.stop_reason, 'cancelled')
        self.assertEqual(result.usage.tool_calls, 1)
        self.assertFalse(self.results())

    async def test_successful_retry_at_round_eight(self):
        async def model(messages, **options):
            self.calls.append(messages.copy())
            if len(self.calls) == 8:
                (self.root/'a.md').write_text('新版本')
            if len(self.calls) == 9:
                self.assertTrue(options['tools'])
                self.assertIn('新版本', messages[-1]['content'])
                return answer()
            return batch(self.read)
        response = await self.agent(model).process(self.req)
        self.assertEqual(response.stop_reason, 'completed')
        self.assertEqual(response.usage.tool_calls, 5)

    async def test_poll_deadline_preserves_batch_pairing(self):
        async def model(messages, **options):
            if options['tools']:
                return batch(self.read, self.read, tool(path='b.md'))
            return answer()
        policy = ToolPolicy(polling=Polling(10, 10, 5))
        response = await self.agent(model, policies={'read_file':policy}).process(self.req)
        self.assertEqual(response.stop_reason, 'loop_guard')
        self.assertEqual(response.usage.tool_calls, 1)
        self.assertEqual(len(self.results()), 3)
        self.assertIn('轮询等待', response.content)
