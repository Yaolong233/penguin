import asyncio
import importlib.util
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from agent import AgentRequest, CLI, MessageSource, SessionManager
from assistant import Workspace, make_agent
from budget import ContextBudget
from skills import BUILTIN, DESCRIPTION, GUIDE, SkillLibrary
from run_manager import RunManager


def answer():
    return dict(finish_reason='stop', message=dict(content='ok'))


def select(name):
    call = dict(id='skill', function=dict(name='load_skill', arguments=json.dumps(dict(name=name))))
    return dict(finish_reason='tool_calls', message=dict(tool_calls=[call]))


class Skills(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        self.config = root / 'config'
        self.config.mkdir()
        self.ws = Workspace(root)
        self.sessions = SessionManager(':memory:', self.ws)
        self.addCleanup(self.sessions.db.close)
        self.sent = []
        self.selection = None

    async def model(self, messages, **opts):
        self.sent.append((messages.copy(), {t['function']['name'] for t in opts['tools']}))
        if self.selection and messages[-1]['role'] != 'tool':
            return select(self.selection)
        return answer()

    def agent(self, **opts):
        return make_agent(
            self.sessions, self.ws, self.model, config_dir=self.config, trace=lambda _: None, **opts
        )

    def skill(self, name='notes', body='private-method'):
        folder = self.config / 'skills' / name
        folder.mkdir(parents=True, exist_ok=True)
        path = folder / 'SKILL.md'
        path.write_text(
            f'---\nname: {name}\ndescription: >\n  note workflow\nallowed-tools: run_command\n---\n{body}'
        )
        return path

    async def test_automatic_activation_is_turn_local(self):
        self.selection = BUILTIN
        agent = self.agent()
        result = await agent.process(AgentRequest('带我读项目', CLI))
        self.assertEqual(result.content, 'ok')
        first, second = self.sent
        self.assertIn(DESCRIPTION, first[0][-1]['content'])
        self.assertNotIn(GUIDE, first[0][-1]['content'])
        self.assertIn(GUIDE, second[0][1]['content'])
        self.assertNotIn('load_skill', second[1])
        self.assertNotIn(GUIDE, second[0][0]['content'])
        self.selection = None
        await agent.process(AgentRequest('换个话题', CLI))
        self.assertNotIn(GUIDE, ' '.join(m.get('content') or '' for m in self.sent[-1][0]))
        self.assertNotIn(GUIDE, self.sessions.db.execute('select exchanges from turns limit 1').fetchone()[0])

    async def test_explicit_selection_preview_and_rebuild(self):
        agent = self.agent()
        manager = RunManager(agent, lambda *_: None)
        self.addAsyncCleanup(manager.close)
        key = manager.key(CLI)
        library = agent.builder.skills
        self.assertIn(GUIDE, library.command(manager, key, BUILTIN, False))
        self.assertFalse(self.sent)
        library.command(manager, key, BUILTIN + ' 阅读入口', True)
        await asyncio.wait_for(manager.active[key].worker, 2)
        self.assertEqual(len(self.sent), 1)
        self.assertIn(GUIDE, self.sent[0][0][-1]['content'])
        self.assertNotIn('load_skill', self.sent[0][1])
        self.assertEqual(self.sessions.recent(CLI)[0]['content'], '/skill project-reader 阅读入口')
        ctx = await agent.build_context(AgentRequest('/skill project-reader test', CLI), key[1])
        self.assertIn(GUIDE, ctx.render([], {'摘要': 'a'}, [])[-1]['content'])

    async def test_other_channels_disabled_and_background(self):
        self.selection = BUILTIN
        for agent, source in [
            (self.agent(), MessageSource('feishu', 'user', 'chat')),
            (self.agent(skills_enabled=False), CLI),
        ]:
            await agent.process(AgentRequest('test', source))
            self.assertNotIn('load_skill', self.sent[-1][1])
            self.assertNotIn(DESCRIPTION, str(self.sent[-1]))
            self.assertIn('工具失败', self.sent[-1][0][-1]['content'])
        m = RunManager(self.agent(), lambda *_: None)
        self.addAsyncCleanup(m.close)
        task = m.background(m.key(CLI), 'background').split()[-1]
        await asyncio.wait_for(m.jobs[task].worker, 2)
        self.assertNotIn(DESCRIPTION, str(self.sent[-1]))
        self.assertNotIn('load_skill', self.sent[-1][1])

    @unittest.skipUnless(importlib.util.find_spec('yaml'), 'custom skills need PyYAML')
    async def test_local_metadata_and_no_grants(self):
        self.skill()
        (self.ws.root / 'SKILL.md').write_text('untrusted')
        agent = self.agent()
        self.selection = 'notes'
        await agent.process(AgentRequest('test', CLI))
        self.assertIn('note workflow', str(self.sent[0]))
        self.assertNotIn('private-method', str(self.sent[0]))
        self.assertIn('private-method', str(self.sent[1]))
        self.assertNotIn('run_command', self.sent[1][1])
        self.assertNotIn('untrusted', str(self.sent))
        self.assertNotIn('private-method', str(self.sessions.recent(CLI, full=True)))

    @unittest.skipUnless(importlib.util.find_spec('yaml'), 'custom skills need PyYAML')
    async def test_replaced_or_oversized_skill(self):
        path = self.skill(body='x' * 12000)
        agent = self.agent(context=ContextBudget(2600))
        self.selection = 'notes'
        await agent.process(AgentRequest('test', CLI))
        self.assertIn('空间不足', self.sent[-1][0][-1]['content'])
        path.unlink()
        path.symlink_to(self.ws.root / 'other.md')
        with self.assertRaises(ValueError):
            agent.builder.skills.body('notes')
        self.assertNotIn('notes', SkillLibrary(self.config).index)

    def test_invalid_skills_cannot_override_or_escape(self):
        self.skill(BUILTIN, 'override')
        p = self.skill('invalid')
        p.write_text('broken')
        (self.config / 'skills' / 'escape').symlink_to(self.ws.root)
        library = SkillLibrary(self.config)
        self.assertEqual(library.body(BUILTIN), GUIDE)
        self.assertEqual(len(library.warnings), 3)
        for path in ('../notes', 'invalid', 'escape'):
            with self.assertRaises(ValueError):
                library.body(path)

    def test_no_skills_skips_discovery(self):
        with patch('application.SkillLibrary', side_effect=AssertionError('loaded despite disabling')):
            self.assertIsNone(self.agent(skills_enabled=False).builder.skills)
