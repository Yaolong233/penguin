import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from agent import AgentRequest, CLI, MessageSource, SessionManager
from assistant import Workspace, make_agent
from context_builder import ContextProvider


def background(messages):
    return json.loads(messages[-1]['content'].splitlines()[1])


class ContextTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.config = self.root / 'config'
        self.config.mkdir()
        workspace = self.root / 'notes'
        workspace.mkdir()
        self.ws = Workspace(workspace)
        self.sessions = SessionManager(':memory:', self.ws)
        self.addCleanup(self.sessions.db.close)
        self.sent = []
        self.trace = []

    async def model(self, messages, **options):
        self.sent.append(messages.copy())
        return dict(finish_reason='stop', message=dict(content='ok'))

    def agent(self, *providers, model=None):
        return make_agent(self.sessions, self.ws, model or self.model, trace=self.trace.append,
                          config_dir=self.config, providers=providers)

    async def test_config_precedence_runtime_and_history(self):
        (self.ws.root / 'AGENTS.md').write_text('workspace-marker')
        for name in ('SOUL', 'AGENTS', 'USER'):
            (self.config / f'{name}.md').write_text(f'{name}-marker')
        agent = self.agent()
        await agent.process(AgentRequest('原始问题', CLI))
        system = self.sent[0][0]['content']
        self.assertLess(system.index('SOUL-marker'), system.index('AGENTS-marker'))
        self.assertNotIn('USER-marker', system)
        self.assertNotIn('workspace-marker', str(self.sent))
        data = background(self.sent[0])
        self.assertEqual(data['USER.md'], 'USER-marker')
        env = data['环境']
        self.assertEqual(env['workspace'], str(self.ws.root))
        self.assertEqual(env['channel'], 'cli')
        self.assertTrue(all(env[k] for k in ('date', 'weekday', 'timezone', 'os')))
        (self.config / 'USER.md').write_text('updated')
        await agent.process(AgentRequest('继续', CLI))
        self.assertEqual(background(self.sent[1])['USER.md'], 'updated')
        self.assertNotIn('USER-marker', str(self.sent[1]))
        self.assertEqual([m['content'] for m in self.sessions.recent(CLI)], ['原始问题', 'ok', '继续', 'ok'])
        self.assertNotIn('marker', str(self.trace))

    async def test_non_owner_does_not_read_settings(self):
        agent = self.agent()
        with patch('context_builder.read_setting', side_effect=AssertionError('unauthorized')):
            for kind in ('private', 'group'):
                source = MessageSource('feishu', 'unknown-user', 'chat-id', kind)
                await agent.process(AgentRequest('q', source))
                env = background(self.sent[-1])['环境']
                self.assertEqual(env['chat_type'], kind)
                self.assertNotIn('workspace', env)
                self.assertNotIn('unknown-user', str(self.sent))
                self.assertNotIn('chat-id', str(self.sent))

    async def test_conditional_provider_runs_once_per_turn(self):
        loads = []

        async def plugin(turn):
            loads.append(turn.session_id)
            return 'plugin-data'

        async def model(messages, **options):
            if messages[-1]['role'] == 'tool':
                return await self.model(messages, **options)
            self.sent.append(messages.copy())
            call = dict(id='item', function=dict(name='find_files', arguments='{}'))
            return dict(finish_reason='tool_calls', message=dict(tool_calls=[call]))

        agent = self.agent(ContextProvider('plugin', plugin, when=lambda t: t.request.content == 'yes'),
                           model=model)
        await agent.process(AgentRequest('yes', CLI))
        self.assertEqual(self.sent[0], self.sent[1][:2])
        self.assertNotIn('plugin-data', self.sent[0][0]['content'])
        self.assertEqual(background(self.sent[0])['plugin'], 'plugin-data')
        await agent.process(AgentRequest('no', CLI))
        self.assertEqual(loads, ['main'])
        self.assertNotIn('plugin-data', str(self.sent[2:]))

    async def test_preview_has_no_side_effects(self):
        (self.config / 'USER.md').write_text('private-value')
        preview = await self.agent().build_context(AgentRequest('', CLI), self.sessions.resolve(CLI))
        self.assertIn('USER.md', preview.sizes)
        self.assertNotIn('private-value', preview.describe([]))
        self.assertEqual(self.sent, [])
        self.assertEqual(self.sessions.recent(CLI), [])

    async def test_invalid_settings_stop_before_model(self):
        path = self.config / 'SOUL.md'
        path.symlink_to(self.root / 'outside')
        for data in (None, b'x' * 65537, b'\xff'):
            if data is not None:
                path.unlink()
                path.write_bytes(data)
            result = await self.agent().process(AgentRequest('q', CLI))
            self.assertEqual(result.stop_reason, 'error')
        self.assertEqual(self.sent, [])
        self.assertEqual(self.sessions.recent(CLI), [])

    def test_duplicate_provider_name_is_rejected(self):
        with self.assertRaises(ValueError):
            self.agent(ContextProvider('USER.md', lambda turn: 'override'))
