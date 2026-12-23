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

    async def test_learning_across_completed_tasks_and_sessions(self):
        self.manager.user_text(self.key, '我喜欢简短的回答')
        await self.manager.active[self.key].worker
        self.assertIn('简洁回答', self.command('/candidates'))
        self.assertNotIn('简洁回答', self.command('/recall', '回答详略'))
        self.assertFalse(self.agent.memory.entries())
        other = self.start()
        other.sessions.create(CLI, 'other')
        key = other.key(CLI)
        other.user_text(key, '以后请回答简洁一点')
        await other.active[key].worker
        self.assertNotIn('长期记忆', self.sent[1][-1]['content'])
        self.assertIn('自动学习', self.command('/memory'))
        self.assertIn('暂无', self.command('/candidates'))
        await self.agent.process(AgentRequest('介绍缓存', CLI))
        self.assertEqual(len(self.sent), 3)
        self.assertIn('简洁回答', self.sent[-1][-1]['content'])
        self.assertNotIn('候选偏好', str(self.agent.sessions.recent(CLI, full=True)))

    def test_closed_vocabulary_and_no_quoted_or_temporary_inputs(self):
        for text in (
            '这次请简洁回答',
            '我不喜欢简洁回答',
            '他说我喜欢简洁回答',
            '“我喜欢简洁回答”',
            '我喜欢简洁回答吗？',
            '我喜欢简洁回答，密码是abc',
            '我喜欢简洁回答\n我喜欢简洁回答',
            '我喜欢自动执行命令',
            '我喜欢简洁回答但不要记住',
            '请翻译：我喜欢简洁回答',
            '我叫张三',
        ):
            self.assertIsNone(self.agent.memory.observe('main', text), text)
        self.assertIn('暂无', self.command('/candidates'))
        for text, value in [
            ('我喜欢用 Markdown 回答', 'Markdown'),
            ('我偏好先给结论，再解释原因', '先给结论'),
            ('我希望你以后都用中文回答', '用中文回答'),
            ('今后请详细回复', '详细回答'),
        ]:
            self.assertIn(value, self.agent.memory.observe('main', text))

    def test_candidate_change_expiry_and_review(self):
        observe = self.agent.memory.observe
        observe('main', '我喜欢简洁回答')
        stale = self.command('/candidates').split()[0]
        observe('main', '我喜欢详细回答')
        with self.assertRaises(ValueError):
            self.command('/accept', stale)
        before = self.command('/candidates').split()[0]
        with self.agent.sessions.db as db:
            db.execute('UPDATE memory_learning SET seen=1')
        observe('main', '我喜欢详细回答')
        cid = self.command('/candidates').split()[0]
        self.assertNotEqual(before, cid)
        self.assertFalse(self.agent.memory.entries())
        self.command('/accept', cid)
        self.assertIn('详细回答', self.command('/memory'))
        with self.assertRaises(ValueError):
            self.command('/dismiss', cid)

    def test_dismiss_forget_and_relearn(self):
        text = '以后请用中文回答'
        self.agent.memory.observe('main', text)
        self.command('/dismiss', self.command('/candidates').split()[0])
        other = self.start().agent.memory
        for _ in range(2):
            self.assertIsNone(other.observe('main', text))
        self.assertIn('已停学', self.command('/candidates'))
        self.command('/relearn', '回答语言')
        for _ in range(2):
            other.observe('main', text)
        mid = self.agent.memory.entries()[0].id
        self.assertIn(mid, self.command('/remember', '我喜欢用中文回答'))
        with self.assertRaisesRegex(ValueError, mid):
            self.command('/remember', '偏好 语言=英文')
        self.command('/forget', mid)
        for _ in range(2):
            other.observe('main', text)
        self.assertFalse(other.entries())
        self.assertIn('已停学', self.command('/candidates'))
        self.assertIsNone(other.db.execute('SELECT value FROM memory_learning').fetchone()[0])

    def test_manual_priority_and_isolation(self):
        observe = self.agent.memory.observe
        observe('main', '我喜欢简洁回答')
        self.assertIn('暂无', self.start('other').control(self.key, '/candidates'))
        mid = self.command('/remember', '我喜欢详细回答').split()[-1]
        self.assertIn('暂无', self.command('/candidates'))
        for _ in range(2):
            self.assertIn(mid, observe('main', '我喜欢简洁回答'))
        self.assertEqual(len(self.agent.memory.entries()), 1)
        self.assertIn('详细回答', self.command('/memory'))

    async def test_failure_isolation_and_opt_out(self):
        async def fail(*args, **kwargs):
            raise ValueError('offline')

        async def echo(*args, **kwargs):
            return dict(finish_reason='stop', message=dict(content='我喜欢简洁回答'))

        request = AgentRequest('我喜欢简洁回答', CLI)
        for manager, req in [
            (self.start(learning=False), request),
            (self.start(memory_enabled=False), request),
            (self.start(model=fail), request),
            (self.start(model=echo), AgentRequest('你好', CLI)),
            (self.manager, AgentRequest(request.content, MessageSource('background', 'local', 'task'))),
            (self.manager, AgentRequest(request.content, MessageSource('qq', 'local', 'room'))),
        ]:
            await manager.agent.process(req)
        self.assertIn('暂无', self.command('/candidates'))
        self.assertFalse(self.agent.memory.entries())
        with self.agent.sessions.db as db:
            db.execute("""CREATE TRIGGER fail_learning BEFORE INSERT ON memory_learning
                          BEGIN SELECT RAISE(ABORT, 'learning disabled'); END""")
        result = await self.agent.process(request)
        self.assertEqual(result.stop_reason, 'completed')
        self.assertEqual(self.agent.sessions.recent(CLI)[-1]['content'], 'ok')
