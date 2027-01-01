import asyncio
from dataclasses import replace
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import AsyncMock

from agent import SessionManager
from application import RuntimeConfig, build_agent
from attachments import collect
from extensions import Catalog
from gateway import Incoming, Gateway
from run_manager import Channel
from tests.test_delegation import answer
from tests.test_gateway import FakeAdapter, OWNER
from tool_registry import load_plugins
from workspace import Workspace

NOTES = Path(__file__).resolve().parents[1] / 'examples' / 'plugins' / 'notes_plugin.json'


class PluginTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.log = self.root / 'log'

    def manifest(self, name, **fields):
        path = self.root / (name + '.json')
        values = dict(id=name, version='1.0.0', api_major=1, kind='tool', entry=name + ':start')
        path.write_text(json.dumps({**values, **fields}))
        (self.root / (name + '.py')).write_text(f"""
from contextlib import contextmanager
from tool_registry import Tool, ToolPolicy
def record(text):
    with open({str(self.log)!r},'a') as out:
        out.write(text)
record('{name}')
@contextmanager
def start():
    try:
        yield [Tool('{name}','sample',lambda:'ok',{{}},policy=ToolPolicy(side_effect=False))]
    finally:
        record('-{name}')
""")
        return path

    def agent(self, bundle):
        ws = Workspace(self.root)
        sessions = SessionManager(':memory:', ws)
        self.addCleanup(sessions.db.close)
        self.model = AsyncMock(return_value=answer('ok'))
        bundle.model_factory = lambda _: self.model
        return build_agent(
            sessions,
            ws,
            RuntimeConfig(extensions=bundle, memory=False, skills=False),
            [],
            lambda _: None,
            config_dir=self.root,
        )

    def test_static_upgrade_and_alias(self):
        for version in ('1.0.0', '2.0.0'):
            path = self.manifest('sample', version=version)
            output = subprocess.check_output(
                [
                    sys.executable,
                    '-B',
                    '-S',
                    str(NOTES.parents[2] / 'penguin'),
                    '--list-plugins',
                    '--plugin-manifest',
                    str(path),
                    '--enable-plugin',
                    'sample',
                    '--disable-plugin',
                    'sample',
                ],
                text=True,
            )
            self.assertIn(version, output)
            self.assertIn('已禁用', output)
            for disabled in ('sample', path, path.with_suffix('.py')):
                with Catalog([path], ['sample'], [disabled]).start() as bundle:
                    self.assertFalse(bundle.tools)
        alias = self.root / 'alias.py'
        alias.hardlink_to(path.with_suffix('.py'))
        self.assertFalse(list(load_plugins([alias], disabled=[path.with_suffix('.py')])))
        with self.assertRaises(ValueError):
            Catalog([path], [], ['sample'], [alias])
        self.assertFalse(self.log.exists())

    def test_preflight(self):
        a = self.manifest('a', requires=['b'])
        b = self.manifest('b', requires=['a'])
        for paths, names in (
            ([a, a], []),
            ([a, b], ['a', 'b']),
            ([a, b], ['a']),
            ([a], ['a']),
            ([a], ['unknown']),
        ):
            with self.assertRaises(ValueError), Catalog(paths, names, []).start():
                self.fail()
        b = self.manifest('b', api_major=2, optional=True)
        with Catalog([b], ['b'], []).start() as bundle:
            self.assertIn('API', bundle.warnings[0])
        with self.assertRaises(ValueError), Catalog([self.manifest('b')], ['b'], []).start(parsers_only=True):
            self.fail()
        self.assertFalse(self.log.exists())

    def test_dependency_order_and_revocation(self):
        a = self.manifest('a', requires=['b'])
        b = self.manifest('b')
        with Catalog([a, b], ['a', 'b'], []).start() as bundle:
            registry = self.agent(bundle).loop.execute
            self.assertTrue(registry.allowed('a'))
            self.assertEqual(self.log.read_text(), 'ba')
        self.assertFalse(registry.allowed('a'))
        self.assertEqual(self.log.read_text(), 'ba-a-b')

    def test_startup_unwind(self):
        a = self.manifest('a')
        for optional, exception in (
            (False, 'RuntimeError'),
            (True, 'RuntimeError'),
            (True, 'KeyboardInterrupt'),
        ):
            b = self.manifest('b', optional=optional)
            b.with_suffix('.py').write_text('raise ' + exception)
            catalog = Catalog([a, b], ['a', 'b'], [])
            self.log.write_text('')
            if optional and exception == 'RuntimeError':
                with catalog.start() as bundle:
                    self.assertEqual(list(bundle.active), ['a'])
                    self.assertTrue(bundle.warnings)
            else:
                with self.assertRaises(KeyboardInterrupt if optional else ValueError), catalog.start():
                    self.fail()
            self.assertEqual(self.log.read_text(), 'a-a')

    async def test_parser_failure_and_timeout(self):
        for body in ('raise RuntimeError', 'import time; time.sleep(30)', "return 'x'*24001"):
            path = self.manifest(
                'bad',
                kind='parser',
                entry='bad:parse',
                suffix='.test',
                requested_capabilities=['attachment.read_selected'],
            )
            path.with_suffix('.py').write_text('def parse(data,limit): ' + body)
            with Catalog([path], ['bad'], []).start() as bundle:
                parser = bundle.parsers['.test']
                if 'sleep' in body:
                    parser.timeout = 0.1
                result = await collect(
                    ['1', '2'],
                    AsyncMock(side_effect=[('a.test', b'private'), ('b.txt', b'hello')]),
                    bundle.parsers,
                )
                self.assertIn('失败', result[0])
                if 'sleep' in body:
                    self.assertIn('超时', result[0]['失败'])
                self.assertIn('hello', result[1]['摘录'])
                self.assertNotIn('private', str(result))
            with self.assertRaisesRegex(ValueError, '关闭'):
                await parser.parse(b'data')

    async def test_private_gateway(self):
        owner = replace(OWNER, channel='qq')
        adapter = FakeAdapter(owner)
        adapter.attachments = True
        adapter.fetch_media = AsyncMock(return_value=('a.NOTE', b'first\n\nthird'))
        with Catalog([NOTES], ['local.notes'], []).start(parsers_only=True) as bundle:
            g = Gateway(self.agent(bundle), adapter, [owner], channels={'qq': Channel()})
            try:

                async def send(msg):
                    await g.receive(msg)
                    await asyncio.sleep(0)
                    while g.manager.active:
                        await asyncio.gather(*(r.worker for r in list(g.manager.active.values())))

                await send(Incoming(owner, '1', 'summarize', attachments=('token123',)))
                self.assertIn('L3 third', str(self.model.await_args))
                self.assertNotIn('token123', str(self.model.await_args))
                self.assertEqual(self.model.await_args.kwargs['tools'], [])
                adapter.fetch_media.return_value = ('a.note', b'\xff')
                await send(Incoming(owner, '2', 'summarize', attachments=('other',)))
                self.assertEqual(self.model.await_count, 1)
                await send(Incoming(owner, '3', 'hello'))
                self.assertEqual(self.model.await_count, 2)
            finally:
                await g.close()
