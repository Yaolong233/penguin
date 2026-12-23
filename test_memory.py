import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from agent import AgentRequest, CLI, MessageSource, SessionManager
from assistant import Workspace, make_agent
from budget import ContextBudget
from tasks import TaskManager


class Memories(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.sent = []
        self.manager = self.start()
        self.agent = self.manager.agent
        self.key = self.manager.key(CLI)

    def start(self, folder='notes', model=None, **options):
        path = self.root / folder
        path.mkdir(exist_ok=True)
        ws = Workspace(path)
        sessions = SessionManager(self.root / 'sessions.db', ws)
        self.addCleanup(sessions.db.close)
        agent = make_agent(
            sessions,
            ws,
            model or self.model,
            trace=lambda _: None,
            config_dir=self.root / 'config',
            **options,
        )
        manager = TaskManager(agent, lambda *_: None)
        self.addAsyncCleanup(manager.close)
        return manager

    async def model(self, messages, **opts):
        self.sent.append(messages.copy())
        return dict(finish_reason='stop', message=dict(content='ok'))

    def command(self, cmd, arg=''):
        return self.manager.control(self.key, cmd, arg)

    async def test_explicit_local_cross_session_restart(self):
        reply = self.manager.user_text(self.key, '请记住：偏好 输出=用短句', online=False)
        self.assertIn('已记住', reply)
        self.assertFalse(self.sent)
        self.agent.sessions.create(CLI, '学习')
        self.agent.sessions.reset(CLI)
        other = self.start()
        await other.agent.process(AgentRequest('解释下缓存', CLI))
        sent = self.sent[-1]
        data = json.loads(sent[-1]['content'].splitlines()[1])
        self.assertEqual(data['长期记忆']['条目'], [dict(类别='偏好', 主题='输出', 内容='用短句')])
        self.assertNotIn('用短句', sent[0]['content'])
        self.assertNotIn('用短句', str(other.agent.sessions.recent(CLI, full=True)))
        self.assertIn('main', self.command('/memory', '短句'))

    async def test_scopes_and_opt_out(self):
        self.command('/remember', '偏好 昵称=小企鹅')
        for manager, source in [
            (self.start('elsewhere'), CLI),
            (self.start(memory_enabled=False), CLI),
            (self.manager, MessageSource('background', 'local', 'task')),
            (self.manager, MessageSource('feishu', 'u', 'chat')),
        ]:
            await manager.agent.process(AgentRequest('昵称', source))
            self.assertNotIn('小企鹅', str(self.sent[-1]))
            if source != CLI or not manager.agent.memory:
                with self.assertRaises(ValueError):
                    manager.control(manager.key(source), '/memory')
        self.assertEqual(len(self.agent.memory.entries()), 1)

    def test_update_conflicts_and_stale_id(self):
        first = self.command('/remember', '事实 A=Desk').split()[-1]
        self.assertIn(first, self.command('/remember', '事实 ａ=desk'))
        self.command('/remember', '事实 B=Desk')
        with self.assertRaisesRegex(ValueError, first):
            self.command('/remember', '事实 A=Chair')
        new = self.command('/update', first + ' Chair').split()[-1]
        self.assertNotEqual(first, new)
        for cmd, arg in [('/forget', first), ('/update', first + ' Table')]:
            with self.assertRaises(ValueError):
                self.command(cmd, arg)
        self.assertIn('Chair', self.command('/memory', new))
        self.command('/forget', new)
        self.assertNotIn('Chair', self.command('/memory'))
        self.assertIn('B = Desk', self.command('/memory'))

    def test_unkeyed_collision_rolls_back(self):
        first = self.command('/remember', '我叫小明').split()[-1]
        self.command('/remember', '我叫小红')
        with self.assertRaises(ValueError):
            self.command('/update', first + ' 我叫小红')
        self.assertIn('小明', self.command('/recall', '我叫什么名字'))

    def test_expiry_and_credentials(self):
        for arg in (
            '密码=abc',
            'api_key=hidden',
            '偏好 token=sk-1234567890abcdef',
            '有效至 2000-01-01',
            '有效至 2999-02-30',
            '有效至 2999/01/01',
            '主题=',
            'x' * 501,
        ):
            with self.assertRaises(ValueError, msg=arg):
                self.command('/remember', arg)
        self.assertFalse(self.agent.memory.entries())
        self.command('/remember', '项目 迭代=接口联调 有效至 2999-12-31')
        self.assertIn('联调', self.command('/recall', '下一步'))
        with self.agent.sessions.db as db:
            db.execute('UPDATE long_term_memory SET expires=1')
        self.assertIn('已过期', self.command('/memory'))
        self.assertNotIn('联调', self.command('/recall', '联调'))

    async def test_relevance_and_limits(self):
        self.command('/remember', '经验 编译=使用 clang')
        self.command('/remember', '项目 登录=待测试')
        self.assertIn('编译', self.command('/recall', 'CLANG'))
        self.assertNotIn('登录', self.command('/recall', '编译报错'))
        self.assertIn('待测试', self.command('/recall', '继续'))
        for i in range(12):
            self.command('/remember', f'偏好 格式{i}=风格{i}')
        self.assertEqual(len(self.agent.memory.select('日历', 1000)), 3)
        self.assertEqual(len(self.agent.memory.select('格式', 1000)), 8)
        self.assertTrue(0 < len(self.agent.memory.select('格式', 120)) < 8)
        self.assertFalse(self.agent.memory.select('格式', 1))
        small = self.start(context=ContextBudget(1400))
        ctx = await small.agent.build_context(AgentRequest('格式', CLI), 'main')
        self.assertLess(len(ctx.memory.selected), 8)
        ctx = await small.agent.build_context(AgentRequest('格式' * 500, CLI), 'main')
        self.assertNotIn('长期记忆', ctx.sizes)
        self.assertIn('格式' * 500, ctx.messages[-1]['content'])

    async def test_revoke_during_tool_loop(self):
        target = self.command('/remember', '偏好 昵称=小企鹅').split()[-1]

        async def model(messages, **opts):
            if self.sent:
                return await self.model(messages, **opts)
            self.sent.append(messages.copy())
            self.command('/forget', target)
            call = dict(id='a', function=dict(name='find_files', arguments='{}'))
            return dict(finish_reason='tool_calls', message=dict(tool_calls=[call]))

        await self.start(model=model).agent.process(AgentRequest('看看文件', CLI))
        self.assertIn('小企鹅', str(self.sent[0]))
        self.assertNotIn('小企鹅', str(self.sent[1]))
        self.assertEqual(self.sent[1][-1]['role'], 'tool')
