"""Offline acceptance scenario across two gateways, local memory and the scheduler."""

import asyncio
from contextlib import AsyncExitStack, asynccontextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import AsyncMock, patch

from agent import CLI, SessionManager
from application import make_agent
from gateway import Gateway, Incoming
from reminders import Reminders
from sharing import Sharing
from run_manager import Channel, RunManager
from tests.test_delegation import answer
from tests.test_gateway import FakeAdapter
from tests.test_reminders import utc
from tests.test_sharing import QQ, WX
from workspace import Workspace


class PersonalAssistant(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.ws = Workspace(Path(directory.name))
        self.now = utc('2030-01-07T08:00')
        self.model = AsyncMock(return_value=answer('分析完成'))

    @asynccontextmanager
    async def running(self):
        async with AsyncExitStack() as stack:
            sessions = SessionManager(self.ws.root / 'db', self.ws)
            stack.callback(sessions.db.close)
            agent = make_agent(sessions, self.ws, self.model, workflow=True, skills_enabled=False,
                               trace=lambda _: None)
            manager = RunManager(agent, lambda *_: None)
            stack.push_async_callback(manager.close)
            self.local = Sharing(manager)
            self.key = manager.key(CLI)
            self.memory = agent.memory
            self.scheduler = Reminders(sessions.db, sessions.root, lambda: self.now)
            self.chats = {}
            for peer in (WX, QQ):
                adapter = FakeAdapter(peer)
                adapter.attachments = True
                adapter.fetch_media = AsyncMock(return_value=('岗位.pdf', b'%PDF-mock'))
                chat = Gateway(agent, adapter, [peer], channels={peer.channel: Channel()})
                stack.push_async_callback(chat.close)
                self.chats[peer] = chat
            yield sessions.db

    async def send(self, peer, event, text, attachments=()):
        chat = self.chats[peer]
        receipt = await chat.receive(Incoming(peer, event, text, attachments=attachments))
        await asyncio.sleep(0)
        while chat.manager.active:
            await asyncio.wait_for(asyncio.gather(*(r.worker for r in list(chat.manager.active.values()))), 5)
        return receipt

    async def test_job_application_across_restart(self):
        async with self.running() as db:
            with patch('attachments.native', AsyncMock(return_value='第1页 文本层：private-job-detail')):
                await self.send(WX, 'upload', '', ('ref',))
            self.model.assert_not_awaited()
            code = db.execute('SELECT code FROM run_questions').fetchone()[0]
            self.assertTrue(await self.chats[WX].deliver(WX))
            change = self.scheduler.prepare('create', '', 'once', '2030-01-07T09:00', 'UTC', '投递简历')
            await change.commit()

        self.now += 3600
        async with self.running():
            self.assertEqual(len(self.scheduler.tick()), 1)
            self.assertTrue((await self.send(WX, 'upload', '', ('ref',))).duplicate)
            self.chats[WX].adapter.fetch_media.assert_not_awaited()
            await self.send(WX, 'answer', f'答 {code} 分析岗位要求')
            self.assertIn('private-job-detail', str(self.model.await_args))
            self.assertTrue(await self.chats[WX].deliver(WX))
            self.assertFalse(await self.chats[WX].deliver(WX))
            self.assertFalse(await self.chats[QQ].deliver(QQ))

            challenge = self.local.command(self.key, '/link', 'qq').split('关联 ')[1].split('」')[0]
            await self.send(QQ, 'link', '关联 ' + challenge)
            self.local.command(self.key, '/link', 'confirm qq')
            self.memory.write('main', '项目', '投递岗位', 'shared-role')
            uid = self.memory.entries()[0].id
            preview = self.local.command(self.key, '/share', f'qq {uid} 7')
            grant = self.local.command(self.key, '/share', 'confirm ' + preview.split()[-1]).split()[-1]
            await self.send(QQ, 'question', '我要投递哪个岗位？')
            self.assertIn('shared-role', str(self.model.await_args))
            self.assertNotIn('private-job-detail', str(self.model.await_args))
            self.local.command(self.key, '/unshare', grant)

        async with self.running():
            self.assertEqual(self.scheduler.tick(), [])
            self.assertEqual(self.scheduler.inbox().count('投递简历'), 1)
            self.assertTrue(await self.chats[QQ].deliver(QQ))  # Binding acknowledgement only.
            self.assertFalse(await self.chats[QQ].deliver(QQ))
            await self.send(QQ, 'again', '我要投递哪个岗位？')
            self.assertNotIn('shared-role', str(self.model.await_args))
            self.assertNotIn('private-job-detail', str(self.model.await_args))
