"""Tencent QQ Bot QR binding and C2C gateway."""

import asyncio
from base64 import b64encode, b64decode
import re
import secrets
import time
from urllib.parse import urlencode, urlsplit

import aiohttp
from channel_io import check_delivery
from gateway import Incoming
from messengers import Offline, PrivateChat, request, show_qr
from provider import model_proxy

API = 'https://api.sgroup.qq.com'
BIND = 'https://q.qq.com/lite/'


class QQ(PrivateChat):
    channel = 'qq'

    @staticmethod
    async def pair(http):
        from cryptography.exceptions import InvalidTag
        from cryptography.hazmat.primitives.ciphers.aead import AESGCM

        key = secrets.token_bytes(32)
        created = await request(http, BIND + 'create_bind_task', {'key': b64encode(key).decode()})
        task = (created.get('data') or {}).get('task_id')
        if created.get('retcode') != 0 or not task:
            raise ValueError('QQ 未签发扫码任务')
        query = urlencode(dict(task_id=task, source='penguin', _wv=2))
        show_qr('https://q.qq.com/qqbot/openclaw/connect.html?' + query, 'QQ')
        while True:
            await asyncio.sleep(2)
            result = await request(http, BIND + 'poll_bind_result', dict(task_id=task))
            data = result.get('data') or {}
            if result.get('retcode') != 0 or data.get('status') not in (0, 1, 2):
                raise ValueError('QQ 授权失败或二维码已过期')
            if data.get('status') == 2:
                try:
                    blob = b64decode(data.get('bot_encrypt_secret') or '', validate=True)
                    secret = AESGCM(key).decrypt(blob[:12], blob[12:], None).decode()
                except (ValueError, InvalidTag):
                    raise ValueError('QQ 授权结果校验失败') from None
                return dict(
                    account=str(data.get('bot_appid') or ''), secret=secret, owner=data.get('user_openid')
                )

    def __init__(self, http, profile, sessions):
        super().__init__(http, profile, sessions)
        if not self.account.isdigit() or not re.fullmatch('[A-Za-z0-9_-]+', self.peer.user_id):
            raise ValueError('QQ 绑定身份无效')
        self.lock = asyncio.Lock()
        self.expires = 0
        self.session = None
        self.seq = None

    async def headers(self):
        async with self.lock:
            if time.monotonic() >= self.expires:
                data = await request(
                    self.http,
                    'https://bots.qq.com/app/getAppAccessToken',
                    dict(appId=self.account, clientSecret=self.secret),
                )
                if not data.get('access_token'):
                    raise ValueError('QQ 未签发令牌，请检查机器人授权')
                self.token = data['access_token']
                self.expires = time.monotonic() + max(0, int(data.get('expires_in', 0)) - 60)
            return {'Authorization': 'QQBot ' + self.token, 'X-Union-Appid': self.account}

    async def verify(self, raw):
        if not isinstance(raw, dict) or raw.get('op') != 0 or raw.get('t') != 'C2C_MESSAGE_CREATE':
            return
        data = raw.get('d')
        if not isinstance(data, dict) or data.get('group_openid') or data.get('guild_id'):
            return
        author = data.get('author')
        if (
            not isinstance(author, dict)
            or author.get('bot')
            or author.get('user_openid') != self.peer.user_id
        ):
            return
        mid, text = data.get('id'), data.get('content', '')
        refs = data.get('attachments') if getattr(self, 'attachments', False) else None
        refs = tuple(refs[:6]) if isinstance(refs, list) else ()
        if (
            isinstance(mid, str)
            and mid.strip()
            and len(mid) <= 512
            and isinstance(text, str)
            and (text.strip() or refs)
        ):
            return Incoming(self.peer, mid, text, attachments=refs)

    async def fetch_media(self, ref, limit):
        from messengers import download_media
        url = ref['url']
        if url.startswith('//'):
            url = 'https:' + url
        parsed = urlsplit(url)
        if parsed.scheme != 'https' or parsed.netloc not in {
            'multimedia.nt.qq.com', 'gchat.qpic.cn', 'c2cpicdw.qpic.cn', 'gchat.qpic.com'
        }:
            raise Offline('非允许的附件来源')
        return str(ref.get('filename', '图片')), await download_media(self.http, url, limit)

    async def connect(self, receive):
        headers = await self.headers()
        data = await request(self.http, API + '/gateway', headers=headers)
        url = data.get('url', '')
        host = urlsplit(url).hostname
        if not host or not host.endswith('.qq.com') or not url.startswith('wss://'):
            raise ValueError('QQ 网关地址异常')
        async with self.http.ws_connect(url, proxy=model_proxy(host)) as ws:
            await self.stream(ws, headers['Authorization'], receive)

    async def stream(self, ws, token, receive):
        loop = asyncio.get_running_loop()
        due = loop.time() + 15
        interval = None
        waiting = False
        while True:
            remaining = due - loop.time()
            try:
                if remaining <= 0:
                    raise asyncio.TimeoutError
                frame = await asyncio.wait_for(ws.receive(), remaining)
            except asyncio.TimeoutError:
                if not interval or waiting:
                    raise Offline('QQ 心跳超时') from None
                await ws.send_json(dict(op=1, d=self.seq))
                waiting = True
                due = loop.time() + interval
                continue
            if frame.type != aiohttp.WSMsgType.TEXT:
                if ws.close_code in (4007, 4009):
                    self.session = self.seq = None
                self.expires = 0
                raise Offline('QQ 连接关闭')
            try:
                packet = frame.json()
            except ValueError:
                raise Offline('QQ 消息格式异常') from None
            op = packet.get('op')
            if op == 10:
                interval = max(1, packet['d']['heartbeat_interval'] / 1000)
                due = loop.time() + interval
                if self.session and self.seq is not None:
                    await ws.send_json(dict(op=6, d=dict(token=token, session_id=self.session, seq=self.seq)))
                else:
                    await ws.send_json(dict(op=2, d=dict(token=token, intents=1 << 25, shard=[0, 1])))
            elif op == 11:
                waiting = False
            elif op in (7, 9):
                if op == 9:
                    self.session = self.seq = None
                    self.expires = 0
                raise Offline('QQ 请求重连')
            elif op == 0:
                if packet.get('t') == 'READY':
                    self.session = packet['d']['session_id']
                    print('QQ 已连接', flush=True)
                elif packet.get('t') == 'C2C_MESSAGE_CREATE':
                    try:
                        await receive(packet)
                    except PermissionError:
                        pass
                self.seq = packet.get('s', self.seq)

    async def post(self, event, context, uid, index, text):
        headers = await self.headers()
        check_delivery()
        result = await request(
            self.http,
            API + f'/v2/users/{self.peer.user_id}/messages',
            dict(msg_type=0, content=text, msg_id=event, msg_seq=index + 1),
            headers=headers,
        )
        return result.get('id')
