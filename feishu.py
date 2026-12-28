"""Feishu private text messages over the official authenticated long connection."""

import asyncio
from contextlib import closing
from dataclasses import replace
from importlib.util import find_spec
import json
import os
from pathlib import Path
import re
import secrets
import sqlite3
import sys
from uuid import uuid5, NAMESPACE_URL

from channel_io import check_delivery
from storage import transaction
from agent import MessageSource, SessionManager
from application import build_agent
from gateway import Gateway, Incoming
from workspace import Workspace


def required(name):
    value = os.getenv(name, '')
    if not value or not re.fullmatch(r'[a-zA-Z0-9_.-]+', value):
        raise ValueError(f'请设置有效的 {name}')
    return value


def decode(raw, app):
    """Accept only records from feishu_ws.dispatcher, never HTTP input."""
    try:
        if raw['app'] != app or raw['sender_tenant'] != raw['tenant']:
            return None
        for name in ('tenant', 'user', 'chat', 'mid'):
            if not isinstance(raw[name], str) or not re.fullmatch(r'[a-zA-Z0-9_.-]{1,256}', raw[name]):
                return None
        text = json.loads(raw['content'])['text']
        if not isinstance(text, str) or not text.strip():
            return None
        text.encode('utf-8')
        source = MessageSource('feishu', raw['user'], raw['chat'], account=app + ':' + raw['tenant'])
        return Incoming(source, raw['mid'], text)
    except (ValueError, TypeError, KeyError, RecursionError):
        return None


def chunks(text):
    # Reserve room for JSON escaping even for control characters.
    if len(json.dumps({'text': text}, ensure_ascii=False).encode()) <= 28000:
        return [text]
    return [text[i : i + 4000] for i in range(0, len(text), 4000)]


class Feishu:
    channel = 'feishu'

    def __init__(self, app, peer, client, db):
        self.app = app
        self.account = peer.account
        self.peer = peer
        self.client = client
        self.db = db

    async def verify(self, raw):
        return decode(raw, self.app)

    def _create(self, text, uid):
        from lark_oapi.api.im.v1 import CreateMessageRequest, CreateMessageRequestBody

        body = (
            CreateMessageRequestBody.builder()
            .receive_id(self.peer.user_id)
            .msg_type('text')
            .content(json.dumps({'text': text}, ensure_ascii=False))
            .uuid(uid)
            .build()
        )
        request = CreateMessageRequest.builder().receive_id_type('open_id').request_body(body).build()
        from lark_oapi.core.exception import ObtainAccessTokenException

        try:
            response = self.client.im.v1.message.create(request)
        except ObtainAccessTokenException as exc:
            code = exc.code if type(exc.code) is int else '未知'
            reason = '平台策略拒绝访问，请联系飞书支持' if code == 21001 else '请检查应用授权'
            print(f'飞书未签发发送令牌（{code}），{reason}。回复已保留。', file=sys.stderr)
            raise RuntimeError('飞书发送令牌不可用') from None
        if not response.success() or not getattr(response.data, 'message_id', None):
            print(f'飞书未确认发送，错误码 {response.code}，等待补发。', file=sys.stderr)
            raise RuntimeError('飞书发送未确认')
        return response.data.message_id

    async def send(self, source, reply):
        if source != self.peer:
            raise PermissionError('收件人不匹配')
        parts = chunks(reply.text)
        row = self.db.execute('SELECT sent FROM feishu_progress WHERE delivery=?', (reply.id,)).fetchone()
        start = row[0] if row else 0
        for index in range(start, len(parts)):
            uid = str(uuid5(NAMESPACE_URL, f'penguin:feishu:{reply.id}:{index}'))
            check_delivery()
            receipt = await asyncio.to_thread(self._create, parts[index], uid)
            if index + 1 == len(parts):
                return receipt
            with transaction(self.db, immediate=True):
                check_delivery(confirmed=True)
                self.db.execute(
                    """INSERT INTO feishu_progress VALUES(?,?) ON CONFLICT(delivery)
                    DO UPDATE SET sent=max(sent,excluded.sent)""",
                    (reply.id, index + 1),
                )
            await asyncio.sleep(0.25)


async def listen(handler):
    env = {
        k: v
        for k, v in os.environ.items()
        if k
        in (
            'PATH',
            'HOME',
            'LANG',
            'FEISHU_APP_ID',
            'FEISHU_APP_SECRET',
            'SSL_CERT_FILE',
            'REQUESTS_CA_BUNDLE',
        )
    }
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        '-B',
        str(Path(__file__).with_name('feishu_ws.py')),
        env=env,
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        limit=1024 * 1024,
    )
    try:
        while line := await proc.stdout.readline():
            try:
                done = await handler(json.loads(line))
            except PermissionError:
                done = False  # Deliberately ignore unrelated senders.
            except sqlite3.Error:
                print('消息未能保存，请检查本地数据库。', file=sys.stderr)
                proc.stdin.write(b'retry\n')
                await proc.stdin.drain()
                continue
            proc.stdin.write(b'ok\n')
            await proc.stdin.drain()
            if done is True:
                await asyncio.sleep(0.3)
                return
        raise ValueError('飞书长连接已退出，请检查应用配置。')
    finally:
        if proc.returncode is None:
            try:
                proc.terminate()
            except ProcessLookupError:
                pass
        await proc.wait()


async def pair(app):
    code = 'penguin-' + secrets.token_hex(6)
    print(f'在飞书中私聊机器人，发送以下配对码（5 分钟内有效）\n{code}', flush=True)

    async def identify(raw):
        event = decode(raw, app)
        if event and event.text.strip() == code:
            print('请核对本人身份后在本地终端设置以下变量。')
            print('export FEISHU_TENANT_KEY=' + raw['tenant'])
            print('export FEISHU_OPEN_ID=' + raw['user'])
            print('export FEISHU_CHAT_ID=' + raw['chat'])
            return True

    try:
        await asyncio.wait_for(listen(identify), 300)
    except asyncio.TimeoutError as exc:
        raise ValueError('配对码已过期，请重新配对。') from exc


async def run(options, config):
    app = required('FEISHU_APP_ID')
    secret = required('FEISHU_APP_SECRET')
    if find_spec('lark_oapi') is None:
        raise ValueError('请安装 lark-oapi，详见 README')
    if options.feishu_pair:
        return await pair(app)
    tenant = required('FEISHU_TENANT_KEY')
    peer = MessageSource(
        'feishu', required('FEISHU_OPEN_ID'), required('FEISHU_CHAT_ID'), account=app + ':' + tenant
    )
    if not os.getenv('ASSISTANT_MODEL') or find_spec('aiohttp') is None:
        raise ValueError('请先配置 ASSISTANT_MODEL 并安装 aiohttp')
    from urllib.parse import urlsplit

    host = urlsplit(os.getenv('ASSISTANT_BASE_URL', 'https://api.openai.com/v1')).hostname
    if host not in ('localhost', '127.0.0.1', '::1') and not os.getenv('ASSISTANT_API_KEY'):
        raise ValueError('请先设置 ASSISTANT_API_KEY')
    import lark_oapi as lark

    client = (
        lark.Client.builder()
        .app_id(app)
        .app_secret(secret)
        .timeout(10)
        .log_level(lark.LogLevel.CRITICAL)
        .build()
    )
    ws = Workspace(options.workspace)
    sessions = SessionManager(Path(__file__).resolve().with_name('.sessions.sqlite3'), ws)
    with closing(sessions.db):
        agent = build_agent(sessions, ws, replace(config, skills=False, memory=False), [], lambda _: None)
        adapter = Feishu(app, peer, client, sessions.db)
        readers = [peer] if options.feishu_read else []
        print(f'🐧 飞书个人私聊 · 正在启动长连接 · 工作区只读权限{"开启" if readers else "关闭"}', flush=True)
        async with Gateway(agent, adapter, [peer], read_access=readers) as gateway:
            await listen(gateway.receive)
