import asyncio
import os
import sqlite3
import threading
from agent import AgentRequest, CLI, MessageSource
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import assistant as app


def run_loop(question, history, workspace, model, trace=lambda _: None, limits=app.DEFAULT_LIMITS):
    context = [dict(role='system', content=app.SYSTEM), *history,
               dict(role='user', content=question)]
    loop = app.AgentLoop(model, workspace.call, app.TOOLS, limits, trace)
    return asyncio.run(loop.run(context)).text


class Checks(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.data = self.root / 'data'
        self.data.mkdir()
        (self.data / 'log.md').write_text('一\n二')
        self.ws = app.Workspace(self.data)

    def session(self, ws=None):
        s = app.SessionManager(self.root / 'db', ws or self.ws)
        self.addCleanup(s.db.close)
        return s

    def agent(self, session, model=app.chat, **limits):
        return app.make_agent(session, self.ws, model, app.Limits(**limits), lambda _: None,
                              config_dir=self.root / "config")

    def test_buffered_commands_survive_pipe_eof(self):
        async def collect():
            lines = []
            async for line in app.console_lines():
                lines.append(line)
                # Let the reader receive EOF before consuming the next buffered command.
                for _ in range(4):
                    await asyncio.sleep(0)
            return lines

        reader, writer = os.pipe()
        commands = ['/memory', '/consolidate 构建', '/quit']
        with os.fdopen(reader, encoding='utf-8') as stream, patch('sys.stdin', stream):
            with os.fdopen(writer, 'w', encoding='utf-8') as pipe:
                pipe.write('\n'.join(commands) + '\n')
            self.assertEqual(asyncio.run(collect()), commands)

    def test_range(self):
        self.assertEqual(self.ws.find_files('log'), 'log.md')
        self.assertEqual(self.ws.read_file('log.md', 2).splitlines()[-1], '2| 二')

    def test_restrictions(self):
        outside = self.root / 'outside.md'
        outside.write_text('private')
        (self.data / 'link.md').symlink_to(outside)
        (self.data / 'folder').symlink_to(self.root)
        (self.data / '.hidden.md').write_text('private')
        (self.data / 'big.md').write_bytes(b'x' * (app.LIMIT+1))
        for p in ['../outside.md', str(outside), 'link.md', 'folder/outside.md',
                  '.hidden.md', 'big.md', 'db.sqlite3']:
            with self.subTest(path=p):
                result = self.ws.call('read_file', json.dumps({'path': p}))
                self.assertTrue(result.startswith('工具失败'))

    def test_unknown_tool(self):
        self.assertTrue(self.ws.call('exec', '{}').startswith('工具失败'))

    def test_response_pairing(self):
        captured = []
        async def send(messages, **options):
            captured.append(dict(messages=messages.copy(), **options))
            if len(captured) == 1:
                choice = dict(finish_reason='tool_calls', message=dict(tool_calls=[
                    dict(id='x1', type='function', function=dict(name='read_file',
                         arguments=json.dumps(dict(path='log.md'))))]))
            else:
                choice = dict(finish_reason='stop', message=dict(content='二 [log.md:2]'))
            return dict(choice, usage=dict(prompt_tokens=10, completion_tokens=3))
        agent = self.agent(self.session(), send)
        result = asyncio.run(agent.process(AgentRequest('看第二行', CLI)))
        self.assertEqual(result.stop_reason, 'completed')
        self.assertEqual(result.session_id, 'main')
        self.assertEqual(result.usage.model_calls, 2)
        self.assertEqual(result.usage.tool_calls, 1)
        self.assertEqual(result.usage.input_tokens, 20)
        self.assertEqual(result.usage.output_tokens, 6)
        self.assertEqual(len(captured), 2)
        self.assertEqual({t['function']['name'] for t in captured[0]['tools']},
                         {'read_file','find_files','recall_tool_result','recall_history','search_text','load_skill'})
        observation = captured[1]['messages'][-1]
        self.assertEqual(observation['tool_call_id'], 'x1')
        self.assertIn('2| 二', observation['content'])

    def test_sessions(self):
        session = self.session()
        name = session.resolve(CLI)
        for i in range(8):
            session.save(CLI, name, str(i), 'ok')
        saved = self.session().recent(CLI)
        self.assertEqual(len(saved), 12)
        self.assertEqual(saved[0]['content'], '2')
        session.create(CLI, 'other')
        self.assertEqual(self.session().recent(CLI), [])
        self.assertEqual(self.session(app.Workspace(self.root)).recent(CLI), [])

    def test_legacy_and_reset(self):
        db = sqlite3.connect(self.root / 'db')
        with db:
            db.execute('CREATE TABLE turns(root TEXT, name TEXT, q TEXT, a TEXT)')
            db.execute('INSERT INTO turns VALUES(?,?,?,?)', (str(self.ws.root), 'study', 'old', 'a'))
        db.close()
        s = self.session()
        self.assertIn('study', s.list_sessions(CLI))
        s.switch(CLI, 'study')
        self.assertEqual(self.session().recent(CLI)[0]['content'], 'old')
        s.reset(CLI)
        self.assertEqual(self.session().recent(CLI), [])
        s.save(CLI, 'study', 'new', 'a')
        self.assertEqual(self.session().recent(CLI)[0]['content'], 'new')
        self.assertEqual(s.db.execute('SELECT COUNT(*) FROM turns').fetchone()[0], 2)

    def test_source_isolation(self):
        s = self.session()
        source = MessageSource('feishu', 'a', 'b')
        s.create(source, 'notes')
        s.save(source, 'notes', 'private', 'a')
        for other in (MessageSource('wechat', 'a', 'b'), MessageSource('feishu', 'c', 'b'),
                      MessageSource('feishu', 'a', 'c'), MessageSource('feishu', 'a', 'b', 'group')):
            self.assertEqual(s.recent(other), [])
            result = asyncio.run(self.agent(s).process(AgentRequest('q', other, 'notes')))
            self.assertEqual(result.stop_reason, 'error')
            self.assertEqual(result.usage.model_calls, 0)
            s.create(other, 'notes')
            self.assertEqual(s.recent(other), [])

    def test_explicit_session(self):
        s = self.session()
        s.create(CLI, 'first')
        s.save(CLI, 'first', 'old', 'a')
        s.create(CLI, 'second')
        def model(messages, **kwargs):
            self.assertEqual([m['content'] for m in messages[1:-1]], ['old', 'a'])
            self.assertTrue(messages[-1]['content'].endswith('[用户消息]\nq'))
            return dict(finish_reason='stop', message=dict(content='answer'))
        result = asyncio.run(self.agent(s, model).process(AgentRequest('q', CLI, 'first')))
        self.assertEqual(result.session_id, 'first')
        self.assertEqual(s.recent(CLI, 'first')[-1]['content'], 'answer')
        self.assertEqual(s.resolve(CLI), 'second')
        self.assertEqual(s.recent(CLI), [])
        self.assertIsNone(result.usage.input_tokens)
        with self.assertRaises(ValueError):
            s.switch(CLI, 'missing')
        with self.assertRaises(ValueError):
            s.create(CLI, 'first')
        self.assertEqual(s.resolve(CLI), 'second')

    def test_refused(self):
        s = self.session()
        with patch('tool_registry.ToolRegistry.dispatch') as call:
            agent = self.agent(s, lambda m, **opts: dict(app.demo(m), finish_reason='refusal'))
            result = asyncio.run(agent.process(AgentRequest('q', CLI)))
            self.assertEqual(result.stop_reason, 'error')
            call.assert_not_called()
        self.assertEqual(s.recent(CLI), [])

    def test_budget_response(self):
        s = self.session()
        agent = self.agent(s, app.demo, tools=1)
        result = asyncio.run(agent.process(AgentRequest('q', CLI)))
        self.assertEqual(result.stop_reason, 'budget_exhausted')
        self.assertEqual(result.usage.model_calls, 2)
        self.assertEqual(result.usage.tool_calls, 1)
        self.assertEqual(s.recent(CLI)[-1]['content'], result.content)

    def test_cancel(self):
        s = self.session()
        started, release = threading.Event(), threading.Event()
        def model(messages, **options):
            started.set()
            release.wait(3)
            return self.batch()
        async def check():
            task = asyncio.create_task(self.agent(s, model).process(AgentRequest('q', CLI)))
            try:
                self.assertTrue(await asyncio.to_thread(started.wait, 2))
                task.cancel()
                await asyncio.sleep(0)
                self.assertFalse(task.done())
            finally:
                release.set()
            self.assertEqual((await task).stop_reason, 'cancelled')
        with patch('tool_registry.ToolRegistry.dispatch') as call:
            asyncio.run(check())
            call.assert_not_called()
        self.assertEqual(s.recent(CLI), [])

    def test_cancelled_worker_holds_only_its_session(self):
        s = self.session()
        s.resolve(CLI)
        s.create(CLI, 'other')
        started, release = threading.Event(), threading.Event()
        seen = []

        def model(messages, **options):
            question = messages[-1]['content'].splitlines()[-1]
            seen.append(question)
            if question == 'first':
                started.set()
                release.wait(3)
                raise OSError('late worker error')
            return dict(finish_reason='stop', message=dict(content='ok'))

        async def check():
            agent = self.agent(s, model)
            first = asyncio.create_task(agent.process(AgentRequest('first', CLI, 'main')))
            try:
                self.assertTrue(await asyncio.to_thread(started.wait, 2))
                first.cancel()
                await asyncio.sleep(0)
                first.cancel()
                queued = asyncio.create_task(agent.process(AgentRequest('second', CLI, 'main')))
                other = await asyncio.wait_for(agent.process(AgentRequest('other', CLI, 'other')), 1)
                self.assertEqual(other.stop_reason, 'completed')
                self.assertEqual(seen, ['first', 'other'])
                self.assertFalse(first.done())
                self.assertFalse(queued.done())
            finally:
                release.set()
            self.assertEqual((await first).stop_reason, 'cancelled')
            self.assertEqual((await queued).stop_reason, 'completed')

        asyncio.run(check())
        self.assertEqual([m['content'] for m in s.recent(CLI, 'main')], ['second', 'ok'])

    def test_cancel_native_tool_mid_batch(self):
        s = self.session()
        calls = []

        async def check():
            started = asyncio.Event()
            async def model(messages, **options):
                return self.batch()

            async def tool(name, args):
                calls.append(name)
                started.set()
                try:
                    await asyncio.Event().wait()
                finally:
                    calls.append('cleanup')

            agent = self.agent(s, model)
            agent.loop.execute = tool
            task = asyncio.create_task(agent.process(AgentRequest('q', CLI)))
            await asyncio.wait_for(started.wait(), 1)
            task.cancel()
            self.assertEqual((await task).stop_reason, 'cancelled')

        asyncio.run(check())
        self.assertEqual(calls, ['read_file', 'cleanup'])
        self.assertEqual(s.recent(CLI), [])

    def test_native_model_and_tool_with_finalization(self):
        async def model(messages, **options):
            if options['tools']:
                return self.batch()
            self.assertEqual(messages[2]['content'], 'result')
            return dict(finish_reason='stop', message=dict(content='summary'))

        async def tool(name, args):
            return 'result'

        loop = app.AgentLoop(model, tool, app.TOOLS, app.Limits(tools=1), trace=lambda _: None)
        result = asyncio.run(loop.run([dict(role='user', content='q')]))
        self.assertEqual(result.stop_reason, 'budget_exhausted')
        self.assertIn('summary', result.text)

    def test_ordered_history(self):
        s = self.session()
        def model(messages, **options):
            return dict(finish_reason='stop', message=dict(content=str(len(messages))))
        async def check():
            agent = self.agent(s, model)
            results = await asyncio.gather(*(agent.process(AgentRequest(q, CLI)) for q in 'ab'))
            self.assertEqual([r.content for r in results], ['2', '4'])
        asyncio.run(check())

    def batch(self):
        paths = ['log.md', 'missing.md', 'log.md']
        calls = [dict(id=str(i), type='function', function=dict(
            name='read_file', arguments=json.dumps(dict(path=path))))
            for i, path in enumerate(paths)]
        return dict(finish_reason='tool_calls', message=dict(tool_calls=calls))

    def run_batch(self, **limits):
        requests = []
        def model(messages, **options):
            requests.append((messages.copy(), options))
            if len(requests) == 1:
                return self.batch()
            return dict(finish_reason='stop', message=dict(content='总结'))
        result = run_loop('q', [], self.ws, model, lambda _: None, app.Limits(**limits))
        self.assertEqual(len(requests), 2)
        messages, options = requests[-1]
        results = [m for m in messages if m['role'] == 'tool']
        self.assertEqual([m['tool_call_id'] for m in results], ['0', '1', '2'])
        self.assertIn('2| 二', results[0]['content'])
        self.assertIn('工具失败', results[1]['content'])
        return result, results[2]['content'], options

    def test_continue_after_failure(self):
        text, last, options = self.run_batch()
        self.assertEqual(text, '总结')
        self.assertIn('2| 二', last)
        self.assertTrue(options['tools'])

    def test_partial_batch(self):
        with patch.object(self.ws, 'call', wraps=self.ws.call) as call:
            text, last, options = self.run_batch(tools=2)
            self.assertEqual(call.call_count, 2)
        self.assertIn('未执行', last)
        self.assertIn('1 次失败', text)
        self.assertIn('总结', text)
        self.assertEqual(options['tools'], [])

    def test_finalization_has_separate_iteration(self):
        text, last, options = self.run_batch(iterations=1)
        self.assertIn('迭代次数上限', text)
        self.assertIn('2| 二', last)
        self.assertEqual(options['tools'], [])

    def test_final_request_cannot_execute_tools(self):
        with patch.object(self.ws, 'call', wraps=self.ws.call) as call:
            text = run_loop('q', [], self.ws, lambda m, **opts: app.demo([]),
                                lambda _: None, app.Limits(iterations=1))
            self.assertEqual(call.call_count, 1)
            self.assertIn('未能生成总结', text)

    def test_token_limit(self):
        with patch.object(app, 'chat') as model:
            text = run_loop('q', [], self.ws, model, limits=app.Limits(tokens=10))
            model.assert_not_called()
            self.assertIn('Token', text)

    def test_usage_and_summary_timeout(self):
        requests = []
        def model(messages, **options):
            requests.append(options)
            if len(requests) == 1:
                return dict(self.batch(), total_tokens=96000)
            raise TimeoutError()
        text = run_loop('q', [], self.ws, model, limits=app.Limits(tools=3, tokens=100000))
        self.assertIn('工具调用次数', text)
        self.assertIn('未能生成总结', text)
        self.assertEqual(requests[-1]['tools'], [])

    def test_full_iteration_budget_and_warnings(self):
        warnings = []
        async def model(messages, **options):
            last = messages[-1]['content']
            if last and last.startswith('[执行预算]'):
                warnings.append(last)
            if options['tools']:
                return self.batch()
            return dict(finish_reason='stop', message=dict(content='收尾'))

        # Keep making progress so loop protection does not end the budget test.
        versions = iter(range(300))
        async def tool(name, args):
            return f'version {next(versions)}'

        s = self.session()
        agent = self.agent(s, model)
        agent.loop.execute = tool
        response = asyncio.run(agent.process(AgentRequest('q', CLI)))
        self.assertEqual(response.stop_reason, 'budget_exhausted')
        self.assertEqual(response.usage.iterations, 100)
        self.assertEqual(response.usage.model_calls, 101)
        self.assertEqual(response.usage.tool_calls, 300)
        self.assertEqual(len(warnings), 2)
        self.assertIn('80%', warnings[0])
        self.assertIn('95%', warnings[1])
        self.assertNotIn('[执行预算]', str(s.recent(CLI)))

    def test_long_input_and_measured_usage(self):
        async def model(messages, **options):
            self.assertEqual(options['max_tokens'], 4096)
            usage = dict(prompt_tokens=140000, completion_tokens=17, total_tokens=140017,
                         prompt_cache_hit_tokens=120000, completion_tokens_details={'reasoning_tokens': 9})
            return dict(message=dict(content='ok'), finish_reason='stop', usage=usage)

        result = asyncio.run(self.agent(self.session(), model).process(AgentRequest('字' * 150000, CLI)))
        self.assertEqual(result.stop_reason, 'completed')
        self.assertEqual(result.usage.total_tokens, 140017)
        self.assertEqual(result.usage.cached_tokens, 120000)
        self.assertEqual(result.usage.reasoning_tokens, 9)
        self.assertFalse(result.usage.estimated)

    def test_partial_usage_uses_estimate_without_faking_breakdown(self):
        async def model(messages, **options):
            return dict(message=dict(content='ok'), finish_reason='stop', usage={'prompt_tokens': 17})

        result = asyncio.run(self.agent(self.session(), model).process(AgentRequest('q', CLI)))
        self.assertTrue(result.usage.estimated)
        self.assertGreater(result.usage.total_tokens, 17)
        self.assertEqual(result.usage.input_tokens, 17)
        self.assertIsNone(result.usage.output_tokens)

    def test_explicit_token_limit_also_binds_finalization(self):
        async def model(messages, **options):
            self.assertLess(options['max_tokens'], 1000)
            return dict(self.batch(), usage={'total_tokens': 1000})

        result = asyncio.run(self.agent(self.session(), model, tokens=1000).process(AgentRequest('q', CLI)))
        self.assertEqual(result.usage.model_calls, 1)
        self.assertEqual(result.usage.tool_calls, 0)
        self.assertFalse(result.usage.estimated)
        self.assertIn('Token', result.content)

    def test_window_applies_per_request_not_to_cumulative_usage(self):
        calls = []
        async def model(messages, **options):
            calls.append(options['max_tokens'])
            return dict(self.batch() if len(calls) == 1 else dict(
                finish_reason='stop', message=dict(content='ok')),
                usage=dict(prompt_tokens=300, completion_tokens=800, total_tokens=1100))

        agent = self.agent(self.session(), model)
        agent.loop.context = app.ContextBudget(2000)
        result = asyncio.run(agent.process(AgentRequest('q', CLI)))
        self.assertEqual(result.stop_reason, 'completed')
        self.assertEqual(result.usage.total_tokens, 2200)
        self.assertTrue(all(0 < cap < 2000 for cap in calls))
        history = agent.sessions.recent(CLI)
        agent.loop.context = app.ContextBudget(10)
        stopped = asyncio.run(agent.process(AgentRequest('q', CLI)))
        self.assertIn('上下文', stopped.content)
        self.assertEqual(stopped.usage.model_calls, 0)
        self.assertEqual(agent.sessions.recent(CLI), history)

    def test_limits_reject_invalid_values(self):
        for kwargs in [dict(iterations=0), dict(tokens=-1), dict(tools=0),
                       dict(seconds=float('nan')), dict(seconds=float('inf'))]:
            with self.assertRaises(ValueError):
                app.Limits(**kwargs)

    def test_time_limit(self):
        with patch('budget.time.monotonic', return_value=0) as clock:
            def model(messages, **options):
                self.assertAlmostEqual(options['timeout'], 8)
                clock.return_value = 11
                return self.batch()
            with patch.object(self.ws, 'call') as call:
                text = run_loop('q', [], self.ws, model, limits=app.Limits(seconds=10))
                call.assert_not_called()
                self.assertIn('时间上限', text)


if __name__ == '__main__':
    unittest.main()
