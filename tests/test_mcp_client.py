import asyncio
import importlib.util
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

if __name__ == '__main__':  # Standalone fixture launched from a temporary workspace.
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))

from agent import CLI, SessionManager
from assistant import Workspace, make_agent
from mcp_client import connect, configuration, MODERN, LEGACY
from run_manager import RunManager


# Run as a separate process to exercise actual JSON-RPC framing, cancellation and cleanup.
def fixture(mode):
    def send(**data):
        print(json.dumps(dict(jsonrpc='2.0', **data)), flush=True)

    for line in sys.stdin:
        msg = json.loads(line)
        method = msg['method']
        with open('events', 'a') as f:
            f.write(method + '\n')
        if 'id' not in msg:
            continue
        rid = msg['id']
        params = msg['params']
        if method == 'server/discover' and mode == 'legacy':
            send(id=rid, error={'code': -32601, 'message': 'unsupported'})
            continue
        if mode != 'legacy':
            assert params['_meta']['io.modelcontextprotocol/protocolVersion'] == MODERN
        if method == 'server/discover':
            result = {'supportedVersions': [MODERN], 'capabilities': {'tools': {}}}
        elif method == 'initialize':
            result = {'protocolVersion': LEGACY[0], 'capabilities': {'tools': {}}}
        elif method == 'tools/list':
            tool = {
                'name': 'math.sum',
                'description': 'Add numbers',
                'inputSchema': {
                    'type': 'object',
                    'properties': {'values': {'type': 'array', 'items': {'type': 'integer'}}},
                    'required': ['values'],
                    'additionalProperties': False,
                },
            }
            if 'cursor' not in params:
                result = {'tools': [tool], 'nextCursor': 'next'}
            else:
                assert params['cursor'] == 'next'
                result = {'tools': [dict(tool, name='unused')]}
        elif method == 'tools/call':
            assert 'ASSISTANT_API_KEY' not in os.environ
            assert params['name'] == 'math.sum'
            values = params['arguments']['values']
            if mode == 'wait':
                continue
            if mode == 'disconnect':
                return
            if mode == 'change':
                send(method='notifications/tools/list_changed')
            if mode == 'error':
                result = {'isError': True, 'content': [{'type': 'text', 'text': 'failed'}]}
            else:
                result = {
                    'content': [{'type': 'text', 'text': 'external'}],
                    'structuredContent': {'sum': sum(values)},
                }
        else:
            raise RuntimeError(method)
        send(id=rid, result=result)


@unittest.skipUnless(importlib.util.find_spec('jsonschema'), 'MCP requires jsonschema')
class Integration(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.config = self.root / 'mcp.json'
        self.ws = Workspace(self.root)
        self.store = SessionManager(':memory:', self.ws)
        self.addCleanup(self.store.db.close)
        self.events = self.root / 'events'
        self.results = []

    def configure(self, mode):
        self.config.write_text(
            json.dumps(
                {
                    'mcpServers': {
                        'local': {
                            'command': sys.executable,
                            'args': ['-B', str(Path(__file__).resolve()), '--fixture', mode],
                            'allow': ['math.sum'],
                            'timeout': 1,
                        }
                    }
                }
            )
        )

    async def model(self, messages, **opts):
        if messages[-1]['role'] == 'tool':
            self.results.append(messages[-1]['content'])
            return dict(finish_reason='stop', message=dict(content='done'))
        fn = dict(name='mcp_local__math_sum', arguments=json.dumps({'values': self.values}))
        return dict(finish_reason='tool_calls', message=dict(tool_calls=[dict(id='tool', function=fn)]))

    async def start(self, mode):
        self.configure(mode)
        client = connect(self.config)
        with patch.dict(os.environ, ASSISTANT_API_KEY='must-not-leak'):
            self.server = (await client.__aenter__())[0]
        self.addAsyncCleanup(client.__aexit__, None, None, None)
        agent = make_agent(
            self.store,
            self.ws,
            self.model,
            trace=lambda _: None,
            config_dir=self.root / 'config',
            extra_tools=self.server.tools,
            allow_effects=['mcp_local__math_sum'],
        )
        self.m = RunManager(agent, lambda *_: None)
        self.key = self.m.key(CLI)
        self.addAsyncCleanup(self.m.close)
        self.registry = agent.loop.execute

    async def begin(self, values):
        self.values = values
        self.m.submit(self.key, 'test')
        run = self.m.active[self.key]

        await asyncio.wait_for(run.wait_for_review(), 2)
        return run

    async def approve(self):
        run = await self.begin([2, 4])
        self.m.control(self.key, '/approve', run.review.code)
        await asyncio.wait_for(run.worker, 3)

    async def test_pagination_schema_policy_and_approval(self):
        await self.start('modern')
        self.assertEqual(len(self.server.tools), 2)
        self.assertFalse(self.registry.allowed('mcp_local__unused'))
        self.assertIn('integer', self.registry.describe('mcp_local__math_sum'))
        run = await self.begin([True])
        self.assertIsNone(run.review)
        self.assertIn('INVALID', self.m.control(self.key, '/audit'))
        run = await self.begin([2, 4])
        self.assertIn('math.sum', run.review.preview)
        self.m.control(self.key, '/deny', run.review.code)
        await run.worker
        job = self.m.background(self.key, 'run').split()[-1]
        await self.m.jobs[job].worker
        self.assertNotIn('tools/call', self.events.read_text())
        await self.approve()
        self.assertIn('"sum": 6', self.results[-1])
        self.assertIn('APPROVED · SUCCEEDED', self.m.control(self.key, '/audit'))

    async def test_legacy_and_close(self):
        self.configure('legacy')
        async with connect(self.config) as servers:
            server = servers[0]
            self.assertEqual(server.version, LEGACY[0])
            self.assertIn('notifications/initialized', self.events.read_text())
        self.assertEqual(server.proc.returncode, 0)
        self.assertTrue(server.reader.done())

    async def test_list_change_invalidates(self):
        await self.start('change')
        await self.approve()
        self.assertTrue(self.server.changed)
        self.assertFalse(self.registry.allowed('mcp_local__math_sum'))
        run = await self.begin([1])
        self.assertIsNone(run.review)
        self.assertEqual(self.events.read_text().count('tools/call'), 1)

    async def test_ambiguity_on_disconnect(self):
        await self.start('disconnect')
        await self.approve()
        self.assertIn('UNKNOWN', self.m.control(self.key, '/audit'))
        with self.assertRaises(ValueError):
            self.m.resume(self.key)

    async def test_timeout_sends_cancel(self):
        await self.start('wait')
        await self.approve()
        self.assertIn('UNKNOWN', self.m.control(self.key, '/audit'))
        await self.wait_event('notifications/cancelled')

    async def wait_event(self, event):
        async def wait():
            while event not in await asyncio.to_thread(self.events.read_text):  # noqa: ASYNC110 - external server log
                await asyncio.sleep(0.01)

        await asyncio.wait_for(wait(), 2)

    async def test_user_cancel(self):
        await self.start('wait')
        run = await self.begin([1])
        self.m.control(self.key, '/approve', run.review.code)
        await self.wait_event('tools/call')
        self.m.control(self.key, '/stop')
        await asyncio.wait_for(run.worker, 2)
        await self.wait_event('notifications/cancelled')
        self.assertFalse(self.server.pending)

    async def test_reported_failure(self):
        await self.start('error')
        await self.approve()
        self.assertTrue(self.results[-1].startswith('工具失败'))
        self.assertIn('FAILED', self.m.control(self.key, '/audit'))

    def test_invalid_configuration(self):
        for config in (
            {'url': 'https://example.com'},
            {'command': './relative'},
            {'command': sys.executable, 'args': 'bad'},
        ):
            self.config.write_text(json.dumps({'mcpServers': {'demo': config}}))
            with self.assertRaises(ValueError):
                list(configuration(self.config))


if __name__ == '__main__' and sys.argv[1:2] == ['--fixture']:
    fixture(sys.argv[2])
