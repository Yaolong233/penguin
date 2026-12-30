"""Authenticated private-message boundary. Platform SDKs live in trusted adapters."""

import governance
import asyncio
from dataclasses import dataclass
from functools import partial
import logging
import sqlite3
from typing import Protocol

from agent import MessageSource
from channel_io import Acceptance, Reply
from run_manager import RunManager


@dataclass(frozen=True)
class Incoming:
    source: MessageSource
    event_id: str
    text: str
    context: str = ''
    attachments: tuple = ()


class Adapter(Protocol):
    channel: str
    account: str

    async def verify(self, raw: object) -> Incoming | None:
        """Authenticate the original event and its sender, account and conversation."""
        ...

    async def send(self, source: MessageSource, reply: Reply) -> str:
        """Use reply.id as idempotency key. Return the platform receipt after confirmation."""
        ...


READ_TOOLS = frozenset({'find_files', 'read_file', 'search_text', 'recall_history', 'recall_tool_result'})


class Gateway:
    """One adapter account. Only configured private peers can submit or receive messages."""

    def __init__(self, agent, adapter: Adapter, peers, *, read_access=(), channels=None):
        self.adapter = adapter
        self.peers = frozenset(peers)
        readers = frozenset(read_access)
        if not readers <= self.peers:
            raise ValueError('读取权限必须属于已登记的私聊')
        for source in self.peers:
            if (
                source.channel in ('cli', 'background', 'cron')
                or source.chat_type != 'private'
                or not source.account
                or source.account != adapter.account
                or source.channel != adapter.channel
            ):
                raise ValueError('仅支持当前渠道账号已验证的私聊')
        grants = {source: (READ_TOOLS if source in readers else frozenset()) for source in self.peers}
        if agent.loop.workflow:
            grants = {source: allowed | {'ask_user', 'update_plan'} for source, allowed in grants.items()}
        self.manager = RunManager(agent, lambda *_: None, channels, remote=True, grants=grants)
        self.manager.allow_media = getattr(adapter,'attachments',False)
        self.keys = {source: self.manager.key(source) for source in self.peers}
        if len(self.keys) == 1:
            from sharing import register
            register(self.manager, next(iter(self.keys.values())))
        self.workers = []
        self.media_lock = asyncio.Lock()

    async def receive(self, raw: object) -> Acceptance:
        event = await self.adapter.verify(raw)
        if not isinstance(event, Incoming) or event.source not in self.peers:
            raise PermissionError('未验证或未授权的消息来源')
        if governance.policy(self.manager.db)[0]:
            raise PermissionError('本机已紧急停止')
        key = self.keys[event.source]
        if isinstance(event.text, str) and event.text.strip().partition(' ')[0] in ('关联', '记忆候选'):
            from sharing import handle
            if receipt := handle(self.manager, key, event):
                return receipt
        if event.attachments:
            from attachments import receive
            async with self.media_lock:
                return await receive(self.manager, key, event, self.adapter)
        # Remote text cannot invoke local commands, approvals, or task controls.
        return self.manager.inbox.accept(
            key, event.event_id, event.text, self.manager.channel(key), context=event.context
        )

    def recover(self):
        for key in self.keys.values():
            self.manager.recover_channel(key)

    async def deliver(self, source):
        key = self.keys[source]
        return await self.manager.outbox.deliver(self.manager.owner(key), partial(self.adapter.send, source))

    async def _serve(self, source):
        key = self.keys[source]
        loop = asyncio.get_running_loop()
        check_peer = loop.time() + 30
        while not self.manager.closing:
            try:
                if loop.time() >= check_peer:
                    from attachments import cleanup
                    cleanup(self.manager.db)
                    self.manager.recover_channel(key)
                    check_peer = loop.time() + 30
                else:
                    self.manager.inbox.recover(key)
                if await self.deliver(source):
                    continue
            except sqlite3.Error:
                logging.exception('渠道存储暂时不可用')
            await asyncio.sleep(0.5)

    async def __aenter__(self):
        if self.workers or self.manager.closing:
            raise RuntimeError('渠道已运行或关闭')
        self.recover()
        self.workers = [asyncio.create_task(self._serve(source)) for source in self.peers]
        return self

    async def __aexit__(self, *exc):
        await self.close()

    async def close(self):
        for worker in self.workers:
            worker.cancel()
        await asyncio.gather(*self.workers, return_exceptions=True)
        await self.manager.close()
