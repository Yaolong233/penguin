import asyncio
from base64 import b64decode, b64encode
from importlib.util import find_spec
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch, AsyncMock

from agent import SessionManager
from application import make_agent
from gateway import Gateway
from run_manager import Channel
from workspace import Workspace

if find_spec('aiohttp'):
    import aiohttp
    import qqbot
    import wechat
    from messengers import Offline


class Options(unittest.TestCase):
    def test_local_only(self):
        from assistant import parse_options

        for args in (
            '--wechat',
            '--qq',
            '--qq-pair --wechat-pair',
            '--wechat-pair --web',
            '--chat-read',
            '--online --qq --allow-effect command',
        ):
            with (
                patch('sys.argv', ['penguin', *args.split()]),
                patch('sys.stderr'),
                self.assertRaises(SystemExit),
            ):
                parse_options()


def wx(mid=1, token='ctx'):
    return dict(
        message_id=mid,
        message_type=1,
        from_user_id='owner',
        to_user_id='123',
        context_token=token,
        item_list=[dict(type=1, text_item=dict(text='hello'))],
    )


def qq():
    return dict(
        op=0, t='C2C_MESSAGE_CREATE', s=3, d=dict(author=dict(user_openid='owner'), content='hello', id='abc')
    )


@unittest.skipUnless(find_spec('aiohttp'), 'optional chat dependency')
class Chats(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        ws = Workspace(Path(temp.name))
        self.sessions = SessionManager(ws.root / 'db', ws)
        self.db = self.sessions.db
        self.addCleanup(self.db.close)
        self.profile = dict(account='123', owner='owner', secret='secret', base=wechat.BASE)
        self.wx = wechat.WeChat(None, self.profile, self.sessions)
        self.qq = qqbot.QQ(None, self.profile, self.sessions)

        async def model(messages, **kwargs):
            self.assertFalse(kwargs['tools'])
            return dict(finish_reason='stop', message=dict(content='ok'))

        self.agent = make_agent(self.sessions, ws, model, skills_enabled=False, trace=lambda _: None)

    def gateway(self, adapter):
        g = Gateway(self.agent, adapter, [adapter.peer], channels={adapter.channel: Channel('steer', 60, 60)})
        self.addAsyncCleanup(g.close)
        return g

    async def finish(self, g):
        g.manager.flush(g.keys[g.adapter.peer])
        while g.manager.active:
            await asyncio.gather(*(r.worker for r in list(g.manager.active.values())))

    async def test_only_bound_private_text(self):
        for raw in (
            None,
            {},
            dict(wx(), from_user_id='other'),
            dict(wx(), group_id='g'),
            dict(wx(), to_user_id='other'),
            wx(token=None),
            dict(wx(), message_type=2),
            dict(wx(), item_list=[{'type': 2}]),
        ):
            self.assertIsNone(await self.wx.verify(raw))
        for raw in (
            None,
            {},
            dict(qq(), t='GROUP_AT_MESSAGE_CREATE'),
            dict(qq(), d=dict(qq()['d'], author=dict(user_openid='other'))),
            dict(qq(), d=dict(qq()['d'], group_openid='g')),
        ):
            self.assertIsNone(await self.qq.verify(raw))

    async def test_latest_wechat_context_and_replay(self):
        g = self.gateway(self.wx)
        await g.receive(wx())
        await g.receive(wx(2, 'latest'))
        self.assertTrue((await g.receive(wx(2, 'wrong'))).duplicate)
        await self.finish(g)
        adapter = wechat.WeChat(None, self.profile, self.sessions)
        g.adapter = adapter
        with patch.object(adapter, 'api', AsyncMock(return_value={'ret': 0})) as api:
            self.assertTrue(await g.deliver(adapter.peer))
            msg = api.await_args.kwargs['msg']
            self.assertEqual(msg['context_token'], 'latest')
            self.assertEqual(msg['item_list'][0]['text_item']['text'], 'ok')
            self.assertEqual(msg['to_user_id'], 'owner')

    async def test_wechat_cursor_after_storage(self):
        g = self.gateway(self.wx)
        self.wx.api = AsyncMock(side_effect=[dict(msgs=[wx()], get_updates_buf='cursor'), Offline()])
        with self.assertRaises(Offline):
            await self.wx.connect(g.receive)
        self.assertEqual(self.wx.api.await_args.kwargs['get_updates_buf'], 'cursor')
        self.wx.api = AsyncMock(return_value=dict(msgs=[wx(2)], get_updates_buf='lost'))
        with self.assertRaises(RuntimeError):
            await self.wx.connect(AsyncMock(side_effect=RuntimeError()))
        self.assertEqual(self.db.execute('SELECT cursor FROM chat_cursor').fetchone(), ('cursor',))

    async def test_question_reply_binds_wechat_and_qq(self):
        from tests.test_delegation import calls, answer
        for adapter in (self.wx, self.qq):
            ws = Workspace(Path(self.sessions.root))
            model = AsyncMock(side_effect=[calls(('ask_user', dict(question='哪个版本？'))), answer('ok')])
            self.agent = make_agent(self.sessions, ws, model, workflow=True, trace=lambda _: None)
            g = self.gateway(adapter)
            adapter.post = AsyncMock(return_value='receipt')
            await g.receive(wx() if adapter == self.wx else qq())
            await self.finish(g)
            self.assertTrue(await g.deliver(adapter.peer))
            code = self.db.execute('SELECT code FROM run_questions WHERE answer IS NULL').fetchone()[0]
            text = f'答 {code} 版本一'
            event = wx(2, 'next') if adapter == self.wx else qq()
            if adapter == self.wx:
                event['item_list'][0]['text_item']['text'] = text
            else:
                event['d'].update(content=text, id='second')
            await g.receive(event)
            self.assertTrue((await g.receive(event)).duplicate)
            await asyncio.sleep(0)
            await self.finish(g)
            self.assertTrue(await g.deliver(adapter.peer))
            self.assertEqual(model.await_count, 2)
            field = 1 if adapter == self.wx else 0
            expected = ['ctx', 'next'] if adapter == self.wx else ['abc', 'second']
            self.assertEqual([c.args[field] for c in adapter.post.await_args_list], expected)

    async def test_qq_attachments(self):
        packet = qq()
        data = packet['d']
        data.update(content='', attachments=[dict(filename='a.txt', url='https://multimedia.nt.qq.com/a')])
        self.assertIsNone(await self.qq.verify(packet))
        self.qq.attachments = True
        event = await self.qq.verify(packet)
        with patch('messengers.download_media', AsyncMock(return_value=b'hello')) as download:
            self.assertEqual(await self.qq.fetch_media(event.attachments[0], 10), ('a.txt', b'hello'))
            with self.assertRaises(Offline):
                await self.qq.fetch_media(dict(url='https://multimedia.nt.qq.com@localhost/a'), 10)
            download.assert_awaited_once()

    @unittest.skipUnless(find_spec('cryptography'), 'optional WeChat media dependency')
    async def test_wechat_file(self):
        from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
        key = bytes(range(16))
        cipher = Cipher(algorithms.AES(key), modes.ECB()).encryptor()
        body = cipher.update(b'hello' + bytes([11])*11) + cipher.finalize()
        media = dict(encrypt_query_param='test', aes_key=b64encode(key.hex().encode()).decode())
        message = wx()
        message['item_list'] = [dict(type=4, file_item=dict(file_name='a.txt', media=media))]
        self.assertIsNone(await self.wx.verify(message))
        self.wx.attachments = True
        event = await self.wx.verify(message)
        with patch('messengers.download_media', AsyncMock(return_value=body)):
            self.assertEqual(await self.wx.fetch_media(event.attachments[0], 10), ('a.txt', b'hello'))

    async def test_qq_reply(self):
        g = self.gateway(self.qq)
        await g.receive(qq())
        await self.finish(g)
        with patch.object(
            qqbot,
            'request',
            AsyncMock(side_effect=[dict(access_token='t', expires_in=300), dict(id='receipt')]),
        ) as api:
            self.assertTrue(await g.deliver(self.qq.peer))
            self.assertEqual(api.await_args.args[2], dict(content='ok', msg_type=0, msg_id='abc', msg_seq=1))
            self.assertEqual(api.await_args.kwargs['headers']['Authorization'], 'QQBot t')
            self.assertEqual(self.db.execute('SELECT receipt FROM deliveries').fetchone(), ('receipt',))

    async def test_qq_resume(self):
        def frame(packet):
            return SimpleNamespace(type=aiohttp.WSMsgType.TEXT, json=lambda: packet)

        hello = frame(dict(op=10, d={'heartbeat_interval': 30000}))
        ws = AsyncMock()
        ws.receive.side_effect = [
            hello,
            frame(dict(op=0, t='READY', d=dict(session_id='s'), s=2)),
            frame(qq()),
            frame(dict(op=7)),
            hello,
            frame(dict(op=9)),
        ]
        receive = AsyncMock()
        for _ in range(2):
            with self.assertRaises(Offline):
                await self.qq.stream(ws, 'token', receive)
        receive.assert_awaited_once_with(qq())
        self.assertEqual(
            ws.send_json.await_args.args[0], dict(op=6, d=dict(token='token', session_id='s', seq=3))
        )
        self.assertIsNone(self.qq.session)

    async def test_stop_and_resume_invalidates_old_sender_but_retains_progress(self):
        g = self.gateway(self.qq)
        await g.receive(qq())
        await self.finish(g)
        with self.db:
            self.db.execute('UPDATE deliveries SET body=?', ('a' * 901,))
        sent = []

        async def post(event, context, uid, index, text):
            sent.append(index)
            with self.db:
                self.db.execute('UPDATE governance SET epoch=epoch+2')
            return 'ack'

        with patch.object(self.qq, 'post', post):
            self.assertFalse(await g.deliver(self.qq.peer))
            self.assertEqual(sent, [0])
            with self.db:
                self.db.execute('UPDATE deliveries SET due=0')
            self.assertTrue(await g.deliver(self.qq.peer))
            self.assertEqual(sent, [0, 1])

    async def test_lease_loss_cannot_advance_progress(self):
        g = self.gateway(self.qq)
        await g.receive(qq())
        await self.finish(g)
        with self.db:
            self.db.execute('UPDATE deliveries SET body=?', ('a' * 901,))

        async def post(*args):
            with self.db:
                self.db.execute("UPDATE deliveries SET lease='replacement'")
            return 'ack'

        with patch.object(self.qq, 'post', AsyncMock(side_effect=post)) as send:
            self.assertFalse(await g.deliver(self.qq.peer))
            send.assert_awaited_once()
        self.assertEqual(self.db.execute('SELECT count(*) FROM chat_progress').fetchone(), (0,))

    async def test_resume_partial_send(self):
        from channel_io import Reply

        g = self.gateway(self.qq)
        await g.receive(qq())
        await self.finish(g)
        uid = self.db.execute('SELECT id FROM deliveries').fetchone()[0]
        reply = Reply(uid, 'a' * 900 + '末段')
        with patch.object(self.qq, 'post', AsyncMock(side_effect=['first', Offline()])):
            with self.assertRaises(Offline):
                await self.qq.send(self.qq.peer, reply)
        adapter = qqbot.QQ(None, self.profile, self.sessions)
        with patch.object(adapter, 'post', AsyncMock(return_value='last')) as post:
            self.assertEqual(await adapter.send(adapter.peer, reply), 'last')
            post.assert_awaited_once_with('abc', None, uid, 1, '末段')

    async def test_wechat_pair(self):
        responses = [
            dict(qrcode='id', qrcode_img_content='link'),
            dict(status='scaned_but_redirect', redirect_host='a.weixin.qq.com'),
            dict(
                status='confirmed',
                ilink_bot_id='123',
                ilink_user_id='owner',
                bot_token='secret',
                baseurl=wechat.BASE,
            ),
        ]
        with (
            patch.object(wechat, 'request', AsyncMock(side_effect=responses)) as api,
            patch.object(wechat, 'show_qr'),
            patch('asyncio.sleep', AsyncMock()),
        ):
            self.assertEqual(await self.wx.pair(None), self.profile)
            self.assertTrue(api.await_args.args[1].startswith('https://a.weixin.qq.com/'))

    async def test_redirect(self):
        for url in (
            'http://ilinkai.weixin.qq.com',
            'https://a.weixin.qq.com.attacker.net',
            'https://a.weixin.qq.com@attacker.net',
        ):
            with self.assertRaises(ValueError):
                wechat.origin(url)

    @unittest.skipUnless(find_spec('cryptography'), 'optional QR dependency')
    async def test_qq_qr(self):
        from cryptography.hazmat.primitives.ciphers.aead import AESGCM

        async def api(http, url, body):
            if 'key' in body:
                self.key = b64decode(body['key'])
                return dict(retcode=0, data=dict(task_id='abc'))
            nonce = bytes(12)
            data = nonce + AESGCM(self.key).encrypt(nonce, b'secret', None)
            return dict(
                retcode=0,
                data=dict(
                    status=2, user_openid='owner', bot_appid=123, bot_encrypt_secret=b64encode(data).decode()
                ),
            )

        with (
            patch.object(qqbot, 'request', api),
            patch.object(qqbot, 'show_qr'),
            patch('asyncio.sleep', AsyncMock()),
        ):
            self.assertEqual(await self.qq.pair(None), dict(account='123', owner='owner', secret='secret'))
