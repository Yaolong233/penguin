import asyncio
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from agent import CLI, SessionManager
from application import make_agent
from gateway import Gateway, Incoming
from sharing import Sharing
from run_manager import RunManager, Channel
from tests.test_gateway import FakeAdapter, OWNER
from tests.test_delegation import answer
from workspace import Workspace

QQ = replace(OWNER, channel='qq', user_id='user123456', account='bot123456')
WX = replace(QQ, channel='wechat')


class SharedMemory(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.ws = Workspace(Path(tmp.name))
        self.sessions = SessionManager(self.ws.root / 'db', self.ws)
        self.db = self.sessions.db
        self.addCleanup(self.db.close)
        self.sent = []
        self.events = 0
        self.agent = make_agent(
            self.sessions, self.ws, self.model, skills_enabled=False, trace=lambda _: None
        )
        self.manager = RunManager(self.agent, lambda *_: None)
        self.addAsyncCleanup(self.manager.close)
        self.local = Sharing(self.manager)
        self.g = self.gateway(QQ)
        self.wx = self.gateway(WX)
        self.memory = self.agent.memory
        self.memory.write('secret-session', '偏好', '结构', 'unique-shared')
        self.uid = self.memory.entries()[0].id
        self.memory.write('secret-session', '偏好', '排版', 'never-share')

    def gateway(self, source):
        g = Gateway(self.agent, FakeAdapter(source), [source], channels={source.channel: Channel()})
        self.addAsyncCleanup(g.close)
        return g

    async def model(self, messages, **opts):
        self.sent.append(str(messages))
        return answer('derived-secret' if 'unique-shared' in str(messages) else 'ordinary')

    def command(self, line):
        cmd, _, args = line.partition(' ')
        return self.local.command(self.manager.key(CLI), cmd, args)

    async def send(self, text, g=None):
        g = g or self.g
        self.events += 1
        receipt = await g.receive(Incoming(next(iter(g.peers)), str(self.events), text))
        while g.manager.active:
            await asyncio.gather(*(r.worker for r in list(g.manager.active.values())))
        return receipt

    async def link(self):
        code = self.command('/link qq').split('关联 ')[1].split('」')[0]
        await self.send('关联 ' + code)
        self.assertIn('verified', self.command('/links'))
        self.command('/link confirm qq')
        self.assertNotIn(code, ''.join(self.db.iterdump()))

    def share(self):
        preview = self.command(f'/share qq {self.uid} 1')
        return self.command('/share confirm ' + preview.split()[-1]).split()[-1]

    async def test_isolation_and_revocation(self):
        await self.link()
        self.assertFalse(self.sent)
        await self.send('before')
        self.assertNotIn('unique-shared', self.sent[-1])
        grant = self.share()
        await self.send('qq')
        self.assertIn('unique-shared', self.sent[-1])
        self.assertNotIn('never-share', self.sent[-1])
        self.assertNotIn('secret-session', self.sent[-1])
        await self.send('wechat', self.wx)
        self.assertNotIn('unique-shared', self.sent[-1])
        self.command('/unshare ' + grant)
        await self.send('after')
        self.assertNotIn('unique-shared', self.sent[-1])
        self.assertNotIn('derived-secret', ''.join(self.db.iterdump()))
        self.assertIn('unique-shared', self.memory.command('main', '/memory', ''))

    async def test_change_then_restore(self):
        await self.link()
        self.share()
        self.memory.command('main', '/update', self.uid + ' changed-version')
        await self.send('check')
        self.assertNotIn('changed-version', self.sent[-1])
        self.assertNotIn('unique-shared', self.sent[-1])
        self.assertIn('暂无', self.command('/shares'))

    async def test_revocation_between_submissions(self):
        from channel_io import check_delivery

        await self.link()
        while await self.g.deliver(QQ):
            pass
        for action in ('expire', 'unshare', 'unlink'):
            grant = self.share()
            await self.send('check')
            posted = []

            async def send(source, reply, *, change=action, uid=grant, log=posted):
                check_delivery()
                log.append(0)
                if change == 'expire':
                    with self.db:
                        self.db.execute('UPDATE memory_grants SET until=0')
                elif change == 'unlink':
                    self.command('/unlink qq')
                else:
                    self.command('/unshare ' + uid)
                check_delivery()
                log.append(1)
                return 'ack'

            self.g.adapter.send = send
            self.assertFalse(await self.g.deliver(QQ))
            self.assertEqual(posted, [0])
            self.assertEqual(self.db.execute(
                'SELECT state,body FROM deliveries ORDER BY rowid DESC LIMIT 1'
            ).fetchone(), ('CANCELLED', ''))

    async def test_expire_pending_reply(self):
        await self.link()
        self.share()
        await self.send('check')
        with self.db:
            self.db.execute('UPDATE memory_grants SET until=0')
        while await self.g.deliver(QQ):
            pass
        self.assertNotIn('derived-secret', str(self.g.adapter.sent))
        await self.send('new')
        self.assertNotIn('unique-shared', self.sent[-1])

    async def test_unlink_and_relink(self):
        await self.link()
        self.share()
        self.command('/unlink qq')
        await self.link()
        await self.send('again')
        self.assertNotIn('unique-shared', self.sent[-1])

    async def test_switched_account(self):
        await self.link()
        self.share()
        other = self.gateway(replace(QQ, account='different'))
        await self.send('check', other)
        await self.send('old')
        self.assertTrue(all('unique-shared' not in s for s in self.sent))
        self.assertIn('暂无', self.command('/shares'))

    async def test_challenge_scope_attempts_and_replay(self):
        code = self.command('/link qq').split('关联 ')[1].split('」')[0]
        await self.send('关联 ' + code, self.wx)
        self.assertNotIn('verified', self.command('/links'))
        for _ in range(5):
            await self.send('关联 invalid')
        await self.send('关联 ' + code)
        with self.assertRaises(ValueError):
            self.command('/link confirm qq')
        self.assertFalse(self.sent)
        self.command('/link qq')
        with patch('sharing.time.time', return_value=9999999999):
            self.assertIn('expired', self.command('/links'))

    async def test_candidate_is_local_only(self):
        await self.link()
        await self.send('记忆候选 偏好 用语=简洁')
        self.assertFalse(self.sent)
        uid = self.command('/proposals').split()[0]
        self.assertNotIn('简洁', self.memory.command('main', '/memory', ''))
        self.command('/adopt ' + uid)
        self.assertIn('简洁', self.memory.command('main', '/memory', ''))
        await self.send('hi')
        self.assertNotIn('简洁', self.sent[-1])

    async def test_inflight_revoke(self):
        await self.link()
        grant = self.share()

        async def revoke(messages, **opts):
            if 'unique-shared' in str(messages):
                self.command('/unshare ' + grant)
                return answer('discard-me')
            return answer('rebuilt')

        self.agent.loop.model = revoke
        await self.send('hello')
        self.assertNotIn('discard-me', ''.join(self.db.iterdump()))
        self.assertIn('rebuilt', ''.join(self.db.iterdump()))

    async def test_restart_and_forget(self):
        await self.link()
        self.share()
        sessions = SessionManager(self.ws.root / 'db', self.ws)
        self.addCleanup(sessions.db.close)
        agent = make_agent(sessions, self.ws, self.model, skills_enabled=False, trace=lambda _: None)
        g = Gateway(agent, FakeAdapter(QQ), [QQ], channels={'qq': Channel()})
        self.addAsyncCleanup(g.close)
        await self.send('session2', g)
        self.assertIn('unique-shared', self.sent[-1])
        self.memory.command('main', '/forget', self.uid)
        await self.send('session3', g)
        self.assertNotIn('unique-shared', self.sent[-1])
        self.assertNotIn('derived-secret', self.sent[-1])

    async def test_pending_grant_invalid_after_edit(self):
        await self.link()
        preview = self.command(f'/share qq {self.uid} 1')
        self.memory.command('main', '/update', self.uid + ' new')
        with self.assertRaises(ValueError):
            self.command('/share confirm ' + preview.split()[-1])

    async def test_no_shared_turn(self):
        await self.link()
        self.share()
        await self.send('普通 你好')
        self.assertNotIn('unique-shared', self.sent[-1])

    async def test_cancel_inflight(self):
        await self.link()
        uid = self.share()
        started = asyncio.Event()
        cancelled = asyncio.Event()

        async def wait(messages, **opts):
            if 'unique-shared' in str(messages):
                started.set()
                try:
                    await asyncio.sleep(10)
                finally:
                    cancelled.set()
            return answer('clean')

        self.agent.loop.model = wait
        task = asyncio.create_task(self.send('hello'))
        await asyncio.wait_for(started.wait(), 2)
        self.command('/unshare ' + uid)
        await asyncio.wait_for(task, 2)
        self.assertTrue(cancelled.is_set())
        self.assertIn('clean', ''.join(self.db.iterdump()))
