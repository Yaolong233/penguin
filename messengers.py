"""Single-owner private chats over outbound HTTPS and WebSocket connections."""

import asyncio
from contextlib import closing
from dataclasses import replace
import json
import os
import sys
from urllib.parse import urlsplit

from channel_io import check_delivery
from storage import DEFAULT_DATABASE, transaction
from agent import MessageSource, SessionManager
from application import build_agent
from gateway import Gateway
from provider import model_proxy
from workspace import Workspace


class Offline(Exception):
    """Temporary failure. Do not log URLs, response bodies or credentials."""


async def request(http, url, body=None, *, headers=None, params=None, timeout=15):  # noqa: ASYNC109 - Pass per-request timeouts to aiohttp.
    import aiohttp
    async with http.request(
        'GET' if body is None else 'POST',
        url,
        json=body,
        params=params,
        headers=headers,
        allow_redirects=False,
        timeout=aiohttp.ClientTimeout(total=timeout),
        proxy=model_proxy(urlsplit(url).hostname),
    ) as response:
        if response.status != 200:
            raise Offline(f'HTTP {response.status}')
        try:
            data = await response.json(content_type=None)
        except (ValueError, UnicodeError):
            raise Offline('响应解析失败') from None
        if not isinstance(data, dict):
            raise Offline('响应格式异常')
        return data


def show_qr(link, name):
    import segno

    if not isinstance(link, str) or not link:
        raise ValueError('平台未返回二维码')
    print(f'请用手机{name}扫码，核对账号和授权范围后确认。请勿分享二维码。', flush=True)
    segno.make_qr(link).terminal(compact=True)


class PrivateChat:
    def __init__(self, http, profile, sessions):
        self.http = http
        self.account = profile['account']
        self.secret = profile['secret']
        sender = profile['owner']
        self.peer = MessageSource(self.channel, sender, sender, account=self.account)
        self.db = sessions.db
        self.scope = sessions.scope(self.peer)

    async def send(self, source, reply):
        if source != self.peer:
            raise PermissionError('收件人不匹配')
        row = self.db.execute(
            """SELECT e.event,c.token,coalesce(p.sent,0)
            FROM deliveries d LEFT JOIN delivery_sources s ON s.delivery=d.id
            JOIN inputs i ON i.batch_id=d.task AND (s.input_id IS NULL OR s.input_id=i.id)
            JOIN channel_events e ON e.input_id=i.id AND e.scope=d.scope
            LEFT JOIN reply_context c ON c.input_id=i.id
            LEFT JOIN chat_progress p ON p.delivery=d.id
            WHERE d.id=? AND d.scope=? ORDER BY i.received DESC,i.rowid DESC LIMIT 1""",
            (reply.id, self.scope),
        ).fetchone()
        if not row:
            raise ValueError('找不到私聊原消息')
        event, context, start = row
        for index in range(start, (len(reply.text) + 899) // 900):
            check_delivery()
            receipt = await self.post(
                event, context, reply.id, index, reply.text[index * 900 : (index + 1) * 900]
            )
            if not receipt:
                raise Offline('平台未确认回复')
            if (index + 1) * 900 >= len(reply.text):
                return receipt
            with transaction(self.db, immediate=True):
                check_delivery(confirmed=True)
                self.db.execute(
                    """INSERT INTO chat_progress VALUES(?,?) ON CONFLICT(delivery)
                    DO UPDATE SET sent=max(sent,excluded.sent)""",
                    (reply.id, index + 1),
                )
            await asyncio.sleep(0.2)
        raise ValueError('回复为空或进度异常')

    async def listen(self, receive):
        import aiohttp
        delay = 1
        while True:
            started = asyncio.get_running_loop().time()
            try:
                await self.connect(receive)
            except (Offline, aiohttp.ClientError, asyncio.TimeoutError):
                if asyncio.get_running_loop().time() - started > 60:
                    delay = 1
                print(f'{self.channel} 连接中断，{delay} 秒后重试', file=sys.stderr)
                await asyncio.sleep(delay)
                delay = min(delay * 2, 30)


async def run(options, config):
    import aiohttp
    import keyring
    from wechat import WeChat
    from qqbot import QQ

    cls = WeChat if options.wechat or options.wechat_pair else QQ
    name = cls.channel
    service = 'penguin.personal.chat'
    try:
        async with aiohttp.ClientSession(cookie_jar=aiohttp.DummyCookieJar()) as http:
            if options.wechat_pair or options.qq_pair:
                profile = await asyncio.wait_for(cls.pair(http), 300)
                if not all(
                    isinstance(profile[k], str) and profile[k].strip() for k in ('owner', 'secret', 'account')
                ):
                    raise ValueError('平台未确认本人身份或机器人凭据，未保存绑定')
                keyring.set_password(service, name, json.dumps(profile))
                print(f'{name} 已绑定。可使用 --online --{name} 启动。')
                return
            saved = keyring.get_password(service, name)
            if not saved:
                raise ValueError(f'请先运行 --{name}-pair')
            host = urlsplit(os.getenv('ASSISTANT_BASE_URL', 'https://api.openai.com/v1')).hostname
            if not os.getenv('ASSISTANT_MODEL') or (
                host not in ('localhost', '127.0.0.1', '::1') and not os.getenv('ASSISTANT_API_KEY')
            ):
                raise ValueError('请先配置模型名称与密钥')
            ws = Workspace(options.workspace)
            sessions = SessionManager(DEFAULT_DATABASE, ws)
            with closing(sessions.db):
                adapter = cls(http, json.loads(saved), sessions)
                adapter.attachments = getattr(options, 'attachments', False)
                agent = build_agent(
                    sessions, ws, replace(config, skills=False, memory=False), [], lambda _: None
                )
                readers = [adapter.peer] if options.chat_read else []
                print(f'🐧 {name} 个人私聊 · 工作区只读权限{"开启" if readers else "关闭"}', flush=True)
                async with Gateway(agent, adapter, [adapter.peer], read_access=readers) as gateway:
                    await adapter.listen(gateway.receive)
    except keyring.errors.KeyringError:
        raise ValueError('无法访问系统钥匙串，请先解锁') from None
    except (Offline, asyncio.TimeoutError, aiohttp.ClientError):
        raise ValueError('连接平台失败或扫码超时，请重新尝试') from None


async def download_media(http, url, limit):
    if limit <= 0:
        raise Offline('附件已达上限')
    async with http.get(url, allow_redirects=False, timeout=20, auto_decompress=False) as response:
        if response.status != 200 or (response.content_length or 0) > limit:
            raise Offline('附件不可用或超限')
        data = bytearray()
        async for chunk in response.content.iter_chunked(65536):
            if len(data) + len(chunk) > limit:
                raise Offline('附件超限')
            data.extend(chunk)
        return bytes(data)
