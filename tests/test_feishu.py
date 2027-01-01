import asyncio
import sys
import json
import os
from importlib.util import find_spec
from types import SimpleNamespace
import unittest
from unittest.mock import patch, AsyncMock, Mock

import feishu
import feishu_ws
from agent import MessageSource, SessionManager
from application import make_agent
from channel_io import Reply
from gateway import Gateway
from run_manager import Channel
from workspace import Workspace

APP = 'cli_example'
PEER = MessageSource('feishu', 'ou_self', 'oc_chat', account=APP + ':tenant')
RAW = dict(
    app=APP,
    tenant='tenant',
    sender_tenant='tenant',
    user='ou_self',
    chat='oc_chat',
    mid='om_test',
    content='{"text":"你好"}',
)


class PrivateText(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.ws = Workspace('.')
        self.sessions = SessionManager(':memory:', self.ws)
        self.db = self.sessions.db
        self.addCleanup(self.db.close)
        self.client = Mock()
        self.adapter = feishu.Feishu(APP, PEER, self.client, self.db)

    async def test_gateway_filters_and_deduplicates(self):
        model = AsyncMock(return_value=dict(finish_reason='stop', message=dict(content='hello')))
        agent = make_agent(self.sessions, self.ws, model, skills_enabled=False, trace=lambda _: None)
        gateway = Gateway(agent, self.adapter, [PEER], channels={'feishu': Channel()})
        self.addAsyncCleanup(gateway.close)
        for change in (
            dict(app='other'),
            dict(sender_tenant='other'),
            dict(tenant='x', sender_tenant='x'),
            dict(user='unknown'),
            dict(chat='wrong'),
            dict(mid=''),
            dict(content='bad'),
            dict(content='{"text":" "}'),
            dict(content='[]'),
        ):
            with self.assertRaises(PermissionError):
                await gateway.receive({**RAW, **change})
        model.assert_not_called()
        one = await gateway.receive(RAW)
        two = await gateway.receive(RAW)
        self.assertEqual(one.input_id, two.input_id)
        await gateway.manager.active[gateway.keys[PEER]].worker
        model.assert_awaited_once()
        self.assertEqual(model.call_args.kwargs['tools'], [])
        self.assertEqual(self.db.execute('SELECT q FROM turns').fetchone(), ('你好',))

    async def test_pairing_requires_exact_code_and_never_prints_text(self):
        async def stream(handler):
            self.assertFalse(await handler(RAW))
            self.assertTrue(await handler(dict(RAW, content='{"text":"penguin-123"}')))

        with (
            patch('feishu.listen', stream),
            patch('secrets.token_hex', return_value='123'),
            patch('builtins.print') as log,
        ):
            await feishu.pair(APP)
        output = str(log.call_args_list)
        self.assertEqual(output.count('FEISHU_OPEN_ID='), 1)
        self.assertIn('FEISHU_CHAT_ID=oc_chat', output)
        self.assertNotIn('你好', output)

    async def test_stop_between_feishu_chunks(self):
        from channel_io import Outbox

        outbox = Outbox(self.db)
        owner = ('scope', 'main')
        with self.db:
            outbox.stage_for('delivery', 'task', owner, '企鹅🐧' * 5000)

        async def stop(delay):
            with self.db:
                self.db.execute('UPDATE governance SET stopped=1,epoch=epoch+1')

        self.adapter._create = Mock(return_value='ok')
        with patch('feishu.asyncio.sleep', stop):
            self.assertFalse(await outbox.deliver(owner, lambda reply: self.adapter.send(PEER, reply)))
        self.adapter._create.assert_called_once()
        self.assertEqual(self.db.execute('SELECT sent FROM feishu_progress').fetchone(), (1,))

    async def test_long_reply_resumes_at_failed_chunk(self):
        call = Mock(side_effect=['ok', OSError('offline')])
        self.adapter._create = call
        text = '企鹅🐧' * 5000
        reply = Reply('delivery', text)
        with self.assertRaises(OSError):
            await self.adapter.send(PEER, reply)
        call.side_effect = None
        call.return_value = 'receipt'
        self.assertEqual(await self.adapter.send(PEER, reply), 'receipt')
        args = [c.args for c in call.call_args_list]
        self.assertEqual(args[1], args[2])
        self.assertNotEqual(args[0][1], args[1][1])
        self.assertEqual(''.join(a[0] for a in args[:1] + args[2:]), text)
        with self.assertRaises(PermissionError):
            await self.adapter.send(MessageSource('feishu', 'other', 'oc_chat'), reply)

    def test_system_network_keeps_sdk_headers_and_explicit_options(self):
        for proxy in (None, 'http://localhost:9000'):
            ws = SimpleNamespace(_ws_connect_kwargs=Mock(return_value={'proxy': proxy, 'headers': 'ok'}))
            feishu_ws.use_system_network(ws)
            expected = {'headers': 'ok'}
            if proxy:
                expected['proxy'] = proxy
            self.assertEqual(ws._ws_connect_kwargs(None), expected)

    def test_flags_fail_closed(self):
        from assistant import parse_options

        for args in (
            ['--feishu'],
            ['--feishu-read'],
            ['--feishu-pair', '--demo'],
            ['--online', '--feishu', '--tool-plugin', 'private.py'],
        ):
            with patch('sys.argv', ['penguin', *args]), patch('sys.stderr'), self.assertRaises(SystemExit):
                parse_options()
        with patch.dict(os.environ, {}, clear=True), self.assertRaisesRegex(ValueError, 'FEISHU_APP_SECRET'):
            feishu.required('FEISHU_APP_SECRET')

    async def test_child_pipe_acknowledges_only_after_storage(self):
        spawn = asyncio.create_subprocess_exec
        script = """import sys,json,os
assert 'ASSISTANT_API_KEY' not in os.environ
for i,expected in enumerate(['ok','retry','ok']):
    print(json.dumps({'index':i}),flush=True)
    assert sys.stdin.readline().strip()==expected
"""

        async def child(*args, **kwargs):
            return await spawn(sys.executable, '-c', script, **kwargs)

        import sqlite3

        seen = []

        async def handle(event):
            seen.append(event['index'])
            if event['index'] == 0:
                raise PermissionError()
            if event['index'] == 1:
                raise sqlite3.OperationalError()
            return True

        with (
            patch('asyncio.create_subprocess_exec', child),
            patch.dict(os.environ, ASSISTANT_API_KEY='private'),
            patch('sys.stderr'),
        ):
            await asyncio.wait_for(feishu.listen(handle), 5)
        self.assertEqual(seen, [0, 1, 2])

    @unittest.skipUnless(find_spec('lark_oapi'), 'optional Feishu SDK')
    async def test_real_sdk_event_and_send_request_offline(self):
        import lark_oapi as lark

        records = []
        dispatcher = feishu_ws.dispatcher(lark, records.append)
        for chat, sender, kind in [
            ('group', 'user', 'text'),
            ('p2p', 'app', 'text'),
            ('p2p', 'user', 'image'),
            ('p2p', 'user', 'text'),
        ]:
            data = dict(
                schema='2.0',
                header=dict(
                    event_type='im.message.receive_v1', app_id=APP, tenant_key='tenant', token='secret'
                ),
                event=dict(
                    sender=dict(sender_type=sender, sender_id=dict(open_id='ou_self'), tenant_key='tenant'),
                    message=dict(
                        message_id='om_test',
                        chat_type=chat,
                        chat_id='oc_chat',
                        message_type=kind,
                        content=RAW['content'],
                    ),
                ),
            )
            dispatcher._do_without_validation(json.dumps(data).encode())
        self.assertEqual(records, [RAW])
        create = self.client.im.v1.message.create
        create.return_value = SimpleNamespace(success=lambda: True, data=SimpleNamespace(message_id='om_ack'))
        reply = Reply('delivery', '回答')
        self.assertEqual(await self.adapter.send(PEER, reply), 'om_ack')
        req = create.call_args.args[0]
        self.assertEqual(req.receive_id_type, 'open_id')
        self.assertEqual(req.body.receive_id, 'ou_self')
        self.assertEqual(json.loads(req.body.content), {'text': '回答'})
        create.return_value = SimpleNamespace(success=lambda: False, code=999)
        with patch('sys.stderr'), self.assertRaises(RuntimeError):
            await self.adapter.send(PEER, reply)
        self.assertEqual(req.body.uuid, create.call_args.args[0].body.uuid)

        from lark_oapi.core.exception import ObtainAccessTokenException
        from io import StringIO

        create.side_effect = ObtainAccessTokenException('token', 21001, 'sensitive')
        with patch('sys.stderr', new_callable=StringIO) as err, self.assertRaises(RuntimeError):
            await self.adapter.send(PEER, reply)
        self.assertIn('21001', err.getvalue())
        self.assertNotIn('sensitive', err.getvalue())
