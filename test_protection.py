import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from agent import AgentRequest, CLI, MessageSource, SessionManager
from assistant import Workspace, make_agent
from budget import ContextBudget, estimate_tokens
from compaction import FIELDS, load_checkpoint
from protection import Item, Protection, allowance, records


def reply(text):
    return dict(message=dict(content=text), finish_reason='stop',
                usage=dict(prompt_tokens=100, completion_tokens=50))


class SessionProtection(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.ws = Workspace(Path(tmp.name))
        self.open()
        self.scope = self.store.scope(CLI)
        self.prompts, self.requests, self.updates = [], [], []

    def open(self):
        self.store = SessionManager(self.ws.root / 'db', self.ws)
        self.addCleanup(self.store.db.close)
        self.store.resolve(CLI)

    def add(self, q, a='好'):
        self.store.save(CLI, 'main', q, a, delivered=True)

    def fill(self, n=10):
        for i in range(n):
            self.add(f'记录{i}', 'x' * 8000)

    async def summary(self, messages, **opts):
        self.prompts.append(json.loads(messages[1]['content']))
        state = dict.fromkeys(FIELDS, [])
        state.update(active_task='测试', protection=self.updates)
        return reply(json.dumps(state, ensure_ascii=False))

    async def answer(self, messages, **opts):
        self.requests.append(json.loads(messages[-1]['content'].splitlines()[1]))
        return reply('完成')

    def agent(self):
        return make_agent(self.store, self.ws, self.answer, summary_model=self.summary,
                          trace=lambda _: None, config_dir=self.ws.root / 'empty',
                          context=ContextBudget(28000))

    def rows(self):
        return {i.id: i for i in records(self.store.db, self.scope, 'main', all_states=True)}

    async def ask(self):
        response = await self.agent().process(AgentRequest('继续', CLI))
        self.assertEqual(response.stop_reason, 'completed', response.content)
        return self.requests[-1].get('会话证据', [])

    async def test_choice_straddling_boundary_and_restart(self):
        self.fill(5)
        self.add('怎么管理历史？', 'x'*7900 + 'A 手动压缩，B 自动压缩')
        self.add('B', '好的'+'x'*8000)
        self.add('算了，改成 A', '已修改')
        self.fill(4)
        quotes = await self.ask()
        self.assertEqual(load_checkpoint(self.store.db, self.scope, 'main')[0], 6)
        self.assertIn('手动压缩', str(quotes))
        self.assertEqual({q['user'] for q in quotes}, {'B', '算了，改成 A'})
        self.open()
        self.assertIn('自动压缩', str(await self.ask()))

    async def test_replacement_and_scoped_references(self):
        self.add('选哪个？', 'A 手动，B 自动')
        self.add('B')
        self.add('说明一下')
        self.add('算了，改成 A')
        self.add('禁止外发。以后尽量简短。')
        self.fill()
        self.updates = [dict(id='4.1', priority=1, action='replace', target='2.1', related=[1]),
                        dict(id='5.1', priority=5), dict(id='123.1', priority=0)]
        quotes = await self.ask()
        self.assertEqual(len(self.prompts), 1)
        self.assertEqual(self.prompts[0]['turns'][0]['user_parts'], {'1.1':'选哪个？'})
        self.assertEqual(quotes[0]['user'], '禁止外发。')
        self.assertNotIn('B', [q['user'] for q in quotes])
        self.assertIn('A 手动', str(quotes))
        self.assertEqual(self.rows()['2.1'].changed_by, '4.1')
        self.assertEqual(self.rows()['2.1'].status, 'superseded')
        self.assertEqual(self.rows()['5.2'].priority, 3)
        self.assertNotIn('123.1', self.rows())
        self.open()
        self.updates = []
        self.fill(7)
        self.assertIn('禁止外发', str(await self.ask()))
        self.assertEqual(len(self.prompts), 2)
        self.assertEqual(self.rows()['2.1'].status, 'superseded')
        self.store.create(CLI, 'other')
        self.assertFalse(await self.ask())
        self.store.switch(CLI, 'main')
        self.store.reset(CLI)
        self.assertFalse(self.rows())
        self.assertFalse(await self.ask())

    async def test_partial_degradation_and_expiry(self):
        for text in ['禁止删除文件', '取消吗？', '以后尽量简洁', '撤销简洁偏好',
                     '今天禁止外发', '桌面配色', '无关请求', '另一个话题']:
            self.add(text)
        with self.store.db:
            self.store.db.execute('UPDATE turns SET created_at=1 WHERE rowid=5')
        self.fill()
        self.updates = [dict(id='2.1', priority=1, action='revoke', target='1.1'),
                        dict(id='4.1', priority=1, action='revoke', target='3.1'),
                        dict(id='6.1', priority=2, related=[1]),
                        dict(id='7.1', priority=0, related=[9999]),
                        dict(id='8.1', priority=True), None]
        quotes = await self.ask()
        rows = self.rows()
        self.assertEqual(rows['1.1'].status, 'active')
        self.assertEqual(rows['2.1'].status, 'uncertain')
        self.assertEqual(rows['3.1'].status, 'revoked')
        self.assertEqual(rows['5.1'].status, 'expired')
        self.assertNotIn('今天禁止外发', str(quotes))
        self.assertEqual(rows['6.1'].related, (1,))
        self.assertNotIn('7.1', rows)
        self.assertNotIn('8.1', rows)
        self.assertEqual(len(self.prompts), 1)

    async def test_rollback(self):
        self.add('禁止外发')
        self.fill()
        self.store.db.execute("""CREATE TRIGGER reject_evidence BEFORE INSERT ON session_constraints
            BEGIN SELECT RAISE(ABORT, 'simulated failure'); END""")
        response = await self.agent().process(AgentRequest('继续', CLI))
        self.assertEqual(response.stop_reason, 'error')
        self.assertEqual(load_checkpoint(self.store.db, self.scope, 'main'), (0, {}))
        self.assertFalse(self.rows())
        self.assertFalse(self.requests)

    def test_budget_whole_groups(self):
        self.assertEqual([allowance(w) for w in [128000,256000,1000000,2000000]],
                         [8000,12800,50000,64000])
        self.add('问题', 'x'*12000)
        protection = Protection(self.store.db, self.scope, 'main', 28000)
        items = [Item(2,'2.1','禁止外发',0), Item(3,'3.1','B',1,(1,)),
                 Item(4,'4.1','偏好',3), Item(5,'5.1','新偏好',3)]
        result = protection.select({i.id:i for i in items}, 5, [], [], 200)
        self.assertEqual([r['user'] for r in result], ['禁止外发','新偏好','偏好'])
        self.assertLessEqual(estimate_tokens(result), 200)

    def test_cross_source_and_reset_rejected(self):
        other = MessageSource('qq','person','room')
        self.store.resolve(other)
        self.store.save(other, 'main', '其他', '不应暴露')
        self.add('旧会话', '不应暴露')
        self.store.reset(CLI)
        self.add('新会话')
        protection = Protection(self.store.db, self.scope, 'main', 28000)
        for seq in (1, 2):
            items = protection.apply({'3.1':Item(3,'3.1','新会话',4)},
                                     [dict(id='3.1', priority=2, related=[seq])])
            self.assertEqual(items, {})

    async def test_rolling_explicit_change_and_omission(self):
        self.add('使用 PostgreSQL')
        self.add('禁止删除文件')
        self.fill()
        await self.ask()
        self.add('改成 SQLite')
        self.fill(8)
        self.updates = [dict(id='14.1', priority=1, action='replace', target='1.1')]
        quotes = await self.ask()
        self.assertIn('使用 PostgreSQL', str(self.prompts[1]['evidence']))
        self.assertIn('禁止删除文件', str(quotes))
        self.assertNotIn('PostgreSQL', str(quotes))
        self.assertIn('SQLite', str(quotes))
        self.assertEqual(self.rows()['1.1'].changed_by, '14.1')

    async def test_no_accidental_release(self):
        self.add('禁止外发')
        self.add('不要取消禁止外发')
        self.add('取消别的限制')
        self.fill()
        self.updates = [dict(id=f'{i}.1', priority=1, action='revoke', target='1.1')
                        for i in [2,3]]
        await self.ask()
        self.assertEqual(self.rows()['1.1'].status, 'active')
        self.assertEqual(self.rows()['2.1'].status, 'uncertain')
        self.assertEqual(self.rows()['3.1'].status, 'uncertain')

    async def test_hard_overflow_preserves_rule_without_checkpoint(self):
        self.add('禁止提交代码')
        self.fill(14)
        async def offline(*args, **kwargs):
            raise TimeoutError()
        self.summary = offline
        quotes = await self.ask()
        self.assertIn('禁止提交代码', str(quotes))
        self.assertFalse(self.rows())
        self.assertEqual(load_checkpoint(self.store.db, self.scope, 'main'), (0, {}))

    async def test_explicit_release_and_bad_metadata(self):
        self.add('禁止外发。')
        self.add('撤销「禁止外发」')
        self.add('目标是交付')
        self.fill()
        self.updates = [dict(id='2.1', priority=1, action='revoke', target='1.1'),
                        dict(id='3.1', priority=2, action='replace', target=[])]
        quotes = await self.ask()
        self.assertNotIn('禁止外发', str(quotes))
        self.assertEqual(self.rows()['1.1'].status, 'revoked')
        self.assertEqual(self.rows()['3.1'].status, 'uncertain')

    async def test_corrected_after_question_in_same_session(self):
        self.add('怎么做？', 'A. 手动压缩，B. 自动压缩')
        self.add('B')
        self.add('你能解释一下吗？', '这两种做法的区别')
        self.add('算了还是改成刚刚你说的A方案吧')
        self.fill()
        quotes = await self.ask()
        self.assertIn('手动压缩', str(quotes))
        self.assertEqual(self.rows()['4.1'].related, (1,))
