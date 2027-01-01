"""Weixin iLink private text transport."""

import asyncio
from base64 import b64encode
from getpass import getpass
import re
import secrets

from gateway import Incoming
from messengers import Offline, PrivateChat, request, show_qr

BASE = 'https://ilinkai.weixin.qq.com'
HEADERS = {'iLink-App-Id': 'bot', 'iLink-App-ClientVersion': str(0x02040A)}


def origin(url):
    if not isinstance(url, str) or not re.fullmatch(r'https://[a-z0-9.-]+\.weixin\.qq\.com/?', url):
        raise ValueError('微信服务域名异常')
    return url.rstrip('/')


class WeChat(PrivateChat):
    channel = 'wechat'

    @staticmethod
    async def pair(http):
        base = BASE
        qr = await request(
            http, base + '/ilink/bot/get_bot_qrcode', params={'bot_type': '3'}, headers=HEADERS
        )
        if not qr.get('qrcode'):
            raise ValueError('微信未签发二维码')
        show_qr(qr.get('qrcode_img_content'), '微信')
        params = {'qrcode': qr['qrcode']}
        while True:
            try:
                info = await request(
                    http, base + '/ilink/bot/get_qrcode_status', params=params, headers=HEADERS, timeout=40
                )
            except asyncio.TimeoutError:
                continue
            status = info.get('status')
            if status == 'confirmed':
                return dict(
                    account=info.get('ilink_bot_id'),
                    secret=info.get('bot_token'),
                    owner=info.get('ilink_user_id'),
                    base=origin(info.get('baseurl') or base),
                )
            if status == 'scaned_but_redirect':
                base = origin('https://' + str(info.get('redirect_host')))
            elif status == 'need_verifycode':
                params['verify_code'] = getpass('请输入微信显示的验证码：').strip()
            elif status not in ('wait', 'scaned'):
                raise ValueError('微信扫码失效或授权未完成，请重新配对')
            await asyncio.sleep(1)

    def __init__(self, http, profile, sessions):
        super().__init__(http, profile, sessions)
        self.base = origin(profile['base'])

    async def api(self, method, **body):
        headers = {
            **HEADERS,
            'AuthorizationType': 'ilink_bot_token',
            'Authorization': 'Bearer ' + self.secret,
            'X-WECHAT-UIN': b64encode(str(secrets.randbits(32)).encode()).decode(),
        }
        body['base_info'] = {'channel_version': '2.4.10', 'bot_agent': 'Penguin'}
        data = await request(
            self.http,
            self.base + '/ilink/bot/' + method,
            body,
            headers=headers,
            timeout=45 if method == 'getupdates' else 15,
        )
        if -14 in (data.get('errcode'), data.get('ret')):
            raise ValueError('微信登录过期，请重新运行 --wechat-pair')
        if data.get('ret') or data.get('errcode'):
            raise Offline('微信接口暂不可用')
        return data

    async def verify(self, raw):
        if (
            not isinstance(raw, dict)
            or raw.get('message_type') != 1
            or raw.get('group_id')
            or raw.get('from_user_id') != self.peer.user_id
            or raw.get('to_user_id') not in (None, '', self.account)
        ):
            return
        mid = raw.get('message_id')
        token = raw.get('context_token')
        items = raw.get('item_list')
        if (
            type(mid) not in (str, int)
            or not str(mid).strip()
            or len(str(mid)) > 512
            or not isinstance(token, str)
            or not token
            or not isinstance(items, list)
        ):
            return
        lines = []
        for item in items:
            if isinstance(item, dict) and item.get('type') == 1 and isinstance(item.get('text_item'), dict):
                text = item['text_item'].get('text')
                if isinstance(text, str) and text.strip():
                    lines.append(text)
        refs = ()
        if getattr(self, 'attachments', False):
            refs = tuple(item for item in items if isinstance(item, dict) and item.get('type') in (2, 3, 4, 5))
        if lines or refs:
            return Incoming(self.peer, str(mid), '\n'.join(lines), token, refs[:6])

    async def fetch_media(self, ref, limit):
        from base64 import b64decode
        from urllib.parse import urlencode
        from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
        from cryptography.hazmat.primitives.padding import PKCS7
        from messengers import download_media

        item = ref[{2: 'image_item', 4: 'file_item'}[ref['type']]]
        media = item['media']
        token = media['encrypt_query_param']
        if not isinstance(token, str) or not 0 < len(token) <= 8192 or limit <= 0:
            raise Offline('无效媒体凭据')
        key = bytes.fromhex(item['aeskey']) if item.get('aeskey') else b64decode(media['aes_key'], validate=True)
        if len(key) == 32:
            key = bytes.fromhex(key.decode('ascii'))
        if len(key) != 16:
            raise Offline('无效媒体凭据')
        url = 'https://novac2c.cdn.weixin.qq.com/c2c/download?' + urlencode({'encrypted_query_param': token})
        encrypted = await download_media(self.http, url, limit + 16)
        decrypt = Cipher(algorithms.AES(key), modes.ECB()).decryptor()
        unpad = PKCS7(128).unpadder()
        data = unpad.update(decrypt.update(encrypted) + decrypt.finalize()) + unpad.finalize()
        if len(data) > limit:
            raise Offline('附件超限')
        return str(item.get('file_name', '图片')), data

    async def connect(self, receive):
        row = self.db.execute('SELECT cursor FROM chat_cursor WHERE scope=?', (self.scope,)).fetchone()
        cursor = row[0] if row else ''
        print('微信正在监听私聊', flush=True)
        while True:
            try:
                batch = await self.api('getupdates', get_updates_buf=cursor)
            except asyncio.TimeoutError:
                continue
            for raw in batch.get('msgs') or []:
                try:
                    await receive(raw)
                except PermissionError:
                    continue
            update = batch.get('get_updates_buf')
            if isinstance(update, str) and update and update != cursor:
                with self.db:
                    self.db.execute('INSERT OR REPLACE INTO chat_cursor VALUES(?,?)', (self.scope, update))
                cursor = update
            else:
                await asyncio.sleep(0.5)

    async def post(self, event, context, uid, index, text):
        if not context:
            raise ValueError('缺少微信回复凭据')
        cid = f'{uid}-{index}'
        result = await self.api(
            'sendmessage',
            msg=dict(
                from_user_id='',
                to_user_id=self.peer.user_id,
                client_id=cid,
                message_type=2,
                message_state=2,
                context_token=context,
                item_list=[dict(type=1, text_item=dict(text=text))],
            ),
        )
        return str(result.get('message_id') or cid)
