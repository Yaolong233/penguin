import asyncio
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from agent import AgentRequest, CLI
from assistant import SessionManager, Workspace, make_agent
from provider import Timeouts, chat, model_proxy

try:
    from aiohttp import web
except ImportError:
    web = None


class NetworkRoute(unittest.TestCase):
    def test_local_and_excluded_hosts_never_use_system_proxy(self):
        proxy = 'http://example.test:8080'
        with patch('provider.getproxies', return_value={'https': proxy}), patch(
            'provider.proxy_bypass', side_effect=lambda host: host == 'excluded.test'
        ):
            for host in ('localhost', '127.0.0.1', '::1', 'excluded.test'):
                self.assertIsNone(model_proxy(host))
            self.assertEqual(model_proxy('api.deepseek.com'), proxy)


def frame(delta=None, finish=None, usage=None):
    choices = [] if delta is None else [dict(delta=delta, finish_reason=finish)]
    data = json.dumps(dict(choices=choices, usage=usage), ensure_ascii=False)
    return f'data: {data}\n\n'.encode()


DONE = b'data: [DONE]\n\n'
HEARTBEAT = b': keep-alive\n\n'


@unittest.skipIf(web is None, 'online transport needs aiohttp')
class Transport(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.requests = []
        self.started = asyncio.Event()
        self.closed = asyncio.Event()
        self.parts = []
        self.delay = 0
        server = web.Application()
        server.router.add_post('/v1/chat/completions', self.serve)
        runner = web.AppRunner(server, shutdown_timeout=1)
        await runner.setup()
        self.addAsyncCleanup(runner.cleanup)
        site = web.TCPSite(runner, '127.0.0.1', 0)
        await site.start()
        base = f'http://127.0.0.1:{runner.addresses[0][1]}/v1'
        config = patch.dict(os.environ, ASSISTANT_BASE_URL=base,
                            ASSISTANT_MODEL='test', ASSISTANT_API_KEY='fake')
        config.start()
        self.addCleanup(config.stop)

    async def serve(self, request):
        self.requests.append((request.headers.get('Authorization'), await request.json()))
        if hasattr(self, 'json_response'):
            return web.json_response(self.json_response)
        response = web.StreamResponse(headers={'Content-Type': 'text/event-stream'})
        await response.prepare(request)
        self.started.set()
        try:
            for part in self.parts[len(self.requests) - 1]:
                await response.write(part)
                if self.delay:
                    await asyncio.sleep(self.delay)
        except ConnectionError:
            self.closed.set()
        return response

    async def request(self, **kwargs):
        return await chat([], tools=[], timeout=2, max_tokens=256, settings=Timeouts(**kwargs))

    def agent(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        ws = Workspace(Path(tmp.name))
        (ws.root / 'a.md').write_text('正文')
        sessions = SessionManager(':memory:', ws)
        self.addCleanup(sessions.db.close)
        return make_agent(sessions, ws, trace=lambda _: None, config_dir=ws.root / 'config')

    async def test_fragmented_batch_and_usage(self):
        first = frame(dict(tool_calls=[
            dict(index=0, id='x', function=dict(name='read_', arguments='{"path":')),
            dict(index=1, id='y', function=dict(name='find_files', arguments='{'))]))
        second = frame(dict(tool_calls=[
            dict(index=1, function=dict(arguments='}')),
            dict(index=0, function=dict(name='file', arguments='"a.md"}'))]))
        answer = frame(dict(content='回答'))
        split = answer.index('回'.encode()) + 1
        self.parts = [
            [HEARTBEAT, frame(dict(reasoning_content='opaque-marker')), first, second,
             frame({}, 'tool_calls', dict(prompt_tokens=7, completion_tokens=3)), DONE],
            [answer[:split], answer[split:], frame(dict(content='完成')), frame({}, 'stop'),
             frame(usage=dict(prompt_tokens=25, completion_tokens=5)), DONE]]
        agent = self.agent()
        result = await agent.process(AgentRequest('读取', CLI))
        self.assertEqual(result.content, '回答完成')
        self.assertEqual(result.usage.total_tokens, 40)
        self.assertEqual(result.usage.tool_calls, 2)
        auth, payload = self.requests[0]
        self.assertEqual(auth, 'Bearer fake')
        self.assertEqual(payload['model'], 'test')
        self.assertTrue(payload['stream'])
        self.assertTrue(payload['stream_options']['include_usage'])
        messages = self.requests[1][1]['messages']
        self.assertEqual(messages[-3]['reasoning_content'], 'opaque-marker')
        self.assertEqual([m['tool_call_id'] for m in messages[-2:]], ['x', 'y'])
        self.assertIn('正文', messages[-2]['content'])
        self.assertNotIn('opaque-marker', str(agent.sessions.recent(CLI)))

    async def test_disconnect_never_executes_partial_batch(self):
        call = dict(index=0, id='x', function=dict(name='find_files', arguments='{}'))
        self.parts = [[frame(dict(tool_calls=[call]), 'tool_calls')]]
        agent = self.agent()
        result = await agent.process(AgentRequest('q', CLI))
        self.assertEqual(result.stop_reason, 'error')
        self.assertEqual(result.usage.tool_calls, 0)
        self.assertTrue(result.usage.incomplete)
        self.assertEqual(agent.sessions.recent(CLI), [])

    async def test_heartbeat_does_not_count_as_first_token(self):
        self.delay = .01
        self.parts = [[frame(dict(role='assistant')), frame(usage={'total_tokens': 1})] + [HEARTBEAT]*40]
        with self.assertRaisesRegex(TimeoutError, '首次有效响应'):
            await self.request(first=.12)

    async def test_reasoning_starts_progress_clock(self):
        self.delay = .01
        self.parts = [[frame(dict(reasoning_content='opaque-marker'))] + [HEARTBEAT]*40]
        with self.assertRaisesRegex(TimeoutError, '生成停滞'):
            await self.request(progress=.1)

    async def test_total_stops_active_stream(self):
        self.delay = .01
        self.parts = [[frame(dict(content='x'))]*40]
        with self.assertRaisesRegex(TimeoutError, '请求总时长'):
            await self.request(total=.12)

    async def test_cancellation_closes_connection(self):
        self.delay = .01
        self.parts = [[HEARTBEAT]*80]
        agent = self.agent()
        task = asyncio.create_task(agent.process(AgentRequest('q', CLI)))
        await asyncio.wait_for(self.started.wait(), 1)
        await asyncio.sleep(.03)
        task.cancel()
        self.assertEqual((await task).stop_reason, 'cancelled')
        await asyncio.wait_for(self.closed.wait(), 1)
        self.assertEqual(agent.sessions.recent(CLI), [])

    async def test_bad_tool_arguments_reject_entire_batch(self):
        calls = [dict(index=i, id=str(i), function=dict(name='find_files', arguments=args))
                 for i, args in enumerate(['{}', '{'])]
        self.parts = [[frame(dict(tool_calls=calls), 'tool_calls'), DONE]]
        result = await self.agent().process(AgentRequest('q', CLI))
        self.assertEqual(result.stop_reason, 'error')
        self.assertEqual(result.usage.tool_calls, 0)

    async def test_json_bad_batch_fails_before_any_call(self):
        good = dict(id='a', function=dict(name='find_files', arguments='{}'))
        for bad in [dict(id='b', function=dict(name='find_files', arguments='{')),
                    dict(id='b', function=dict(name='find_files', arguments='[]')),
                    dict(id='b', function=dict(name='', arguments='{}')),
                    dict(id='b', function=dict(name='find_files', arguments={})),
                    dict(good, id='b', type='other'), good]:
            choice = dict(finish_reason='tool_calls', message=dict(tool_calls=[good, bad]))
            self.json_response = dict(choices=[choice])
            agent = self.agent()
            result = await agent.process(AgentRequest('q', CLI))
            self.assertEqual(result.stop_reason, 'error')
            self.assertEqual(result.usage.tool_calls, 0)
            self.assertEqual(agent.sessions.recent(CLI), [])

    async def test_json_requires_one_complete_choice(self):
        call = dict(id='x', function=dict(name='find_files', arguments='{}'))
        valid = dict(finish_reason='stop', message=dict(content='ok'))
        for choices in ([], [valid, valid],
                        [dict(finish_reason='stop', message=dict(tool_calls=[call]))],
                        [dict(finish_reason='tool_calls', message=dict(content='partial'))]):
            self.json_response = dict(choices=choices)
            with self.assertRaises(ValueError):
                await self.request()
        self.json_response = dict(choices=[valid])
        self.assertEqual((await self.request())['message']['content'], 'ok')

    async def test_connect_timeout(self):
        import aiohttp
        async def fail(*args, **kwargs):
            raise aiohttp.ConnectionTimeoutError()
        with patch.object(aiohttp.ClientSession, 'post', fail):
            with self.assertRaisesRegex(TimeoutError, '连接超时'):
                await self.request()

    async def test_remote_http_rejected(self):
        with patch.dict(os.environ, ASSISTANT_BASE_URL='http://example.invalid'):
            with self.assertRaisesRegex(ValueError, 'HTTPS'):
                await self.request()

    async def test_flash_archive_to_file(self):
        from compaction import FIELDS
        from tests.test_deepseek import scenario

        def stream(delta, finish='stop'):
            return [frame(dict(reasoning_content='temporary')),
                    frame(delta, finish, dict(prompt_tokens=4000, completion_tokens=80)), DONE]

        def call(name, **args):
            fn = dict(name=name, arguments=json.dumps(args))
            return stream(dict(tool_calls=[dict(index=0, id=args.get('mode', name),
                                                function=fn)]), 'tool_calls')

        state = dict.fromkeys(FIELDS, [])
        state.update(active_task='青松计划', constraints=['禁止外发'], decisions=['周五交付'])
        self.parts = [
            stream(dict(content=json.dumps(state))),
            call('recall_history', mode='search', query='原始凭证'),
            call('recall_history', mode='expand', turn=1),
            call('read_file', path='ticket.txt'),
            stream(dict(content='Q-7194 F-8352 周五 禁止外发')),
        ]
        with patch.dict(os.environ, ASSISTANT_MODEL='deepseek-flash'):
            await scenario(lambda _: None)
        self.assertEqual(len(self.requests), 5)
        self.assertNotIn('tools', self.requests[0][1])
        self.assertNotIn('Q-7194', str(self.requests[1][1]))
        for i, marker in enumerate(('原始凭证', 'Q-7194', 'F-8352'), 2):
            messages = self.requests[i][1]['messages']
            self.assertIn(marker, messages[-1]['content'])
            self.assertEqual(messages[-2]['reasoning_content'], 'temporary')

        # A valid JSON checkpoint can still undo the user's correction.
        self.requests.clear()
        state.update(decisions=['周三交付'])
        self.parts[0] = stream(dict(content=json.dumps(state)))
        with patch.dict(os.environ, ASSISTANT_MODEL='deepseek-flash'):
            with self.assertRaisesRegex(AssertionError, '摘要保留最新日期'):
                await scenario(lambda _: None)
