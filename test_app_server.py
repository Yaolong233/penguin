"""End-to-end protocol tests with real pipes, isolated storage and a loopback model."""
import asyncio
import json
import os
from pathlib import Path
import sqlite3
import sys
from tempfile import TemporaryDirectory
import unittest

from app_protocol import MAX_FRAME

try:
    from aiohttp import web
except ImportError:
    web = None


def request(method, uid=1, **params):
    return dict(jsonrpc='2.0', id=uid, method=method, params=params)


class AppServer(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.home = Path(temp.name)
        self.workspace = self.home / 'notes'
        self.workspace.mkdir()
        self.db = self.home / 'test.db'
        self.calls = 0
        self.release = asyncio.Event()
        self.started = asyncio.Event()

    async def model(self, req):
        body = await req.json()
        self.calls += 1
        self.started.set()
        await self.release.wait()
        message = dict(content='完成', reasoning_content='HIDDEN')
        finish = 'stop'
        if self.calls == 1 and body['messages'][-1]['content'].endswith('read'):
            finish = 'tool_calls'
            message['tool_calls'] = [dict(id='call', type='function', function=dict(
                name='read_file', arguments='{"path":"a.md"}'))]
        return web.json_response(dict(choices=[dict(message=message, finish_reason=finish)]))

    async def online(self):
        if web is None:
            self.skipTest('online transport needs aiohttp')
        app = web.Application()
        app.router.add_post('/chat/completions', self.model)
        runner = web.AppRunner(app, shutdown_timeout=0.2)
        await runner.setup()
        self.addAsyncCleanup(runner.cleanup)
        await web.TCPSite(runner, '127.0.0.1', 0).start()
        self.url = f'http://127.0.0.1:{runner.addresses[0][1]}'
        await self.spawn()

    async def spawn(self, initialize=True):
        env = dict(PATH=os.defpath, HOME=str(self.home), TMPDIR=str(self.home))
        args = [sys.executable, str(Path(__file__).with_name('app_server.py').resolve()),
                '--workspace', str(self.workspace), '--database', str(self.db)]
        if hasattr(self, 'url'):
            args.extend(['--online', '--require-approval', 'read_file'])
            env.update(ASSISTANT_MODEL='mock', ASSISTANT_BASE_URL=self.url)
        pipe = asyncio.subprocess.PIPE
        self.child = await asyncio.create_subprocess_exec(*args, env=env, cwd=self.home,
                                                         stdin=pipe, stdout=pipe, stderr=pipe)
        self.addAsyncCleanup(self.cleanup_child, self.child)
        self.events = []
        if initialize:
            info = await self.call('initialize', protocol_version=1)
            self.assertEqual(info['protocol_version'], 1)

    async def cleanup_child(self, child):
        if child.returncode is None:
            child.kill()
        await child.wait()

    async def read(self):
        line = await asyncio.wait_for(self.child.stdout.readline(), 5)
        if not line:
            self.fail((await self.child.stderr.read()).decode())
        self.assertNotIn(b'HIDDEN', line)
        self.assertNotIn(b'FILE_SECRET', line)
        return json.loads(line)

    async def send(self, obj):
        self.child.stdin.write(json.dumps(obj).encode() + b'\n')
        await self.child.stdin.drain()

    async def call(self, method, *, fault=None, **params):
        await self.send(request(method, **params))
        while True:
            msg = await self.read()
            if 'method' not in msg:
                break
            self.events.append(msg['params']['event'])
        self.assertEqual(msg['id'], 1)
        if fault:
            self.assertEqual(msg['error']['code'], fault, msg)
        else:
            self.assertIn('result', msg)
            return msg['result']

    async def event(self, kind, state):
        while True:
            for event in self.events:
                if event['kind'] == kind and event['state'] == state:
                    return event
            msg = await self.read()
            self.assertEqual(msg['method'], 'events.item')
            self.events.append(msg['params']['event'])

    async def exited(self):
        self.assertEqual(await asyncio.wait_for(self.child.wait(), 5), 0)
        self.assertEqual(await self.child.stderr.read(), b'')

    async def test_handshake_batch_notifications_and_errors(self):
        await self.spawn(False)
        self.child.stdin.write(b'{\n\xff\n{"id":1,"id":2}\n')
        for _ in range(3):
            self.assertEqual((await self.read())['error']['code'], -32700)
        await self.call('session.list', fault=-32002)
        await self.call('initialize', protocol_version=3, fault=-32001)
        await self.call('initialize', protocol_version=1)
        await self.call('manager.control', fault=-32601)
        await self.call('task.submit', session='main', text='x', request_id='q', source='cli', fault=-32602)
        await self.call('session.history', session='main', limit=True, fault=-32602)
        await self.call('task.submit', session='main', text='x', request_id='q', fault=-32005)
        await self.call('events.subscribe', session='main', cursor=999, fault=-32004)
        await self.send([dict(jsonrpc='2.0', method='session.create', params=dict(name='hidden')),
                         request('session.list', 2), request('runtime.status', 3)])
        batch = await self.read()
        self.assertEqual([m['id'] for m in batch], [2, 3])
        self.assertEqual(batch[0]['result']['sessions'], ['main'])
        for _ in range(2):
            self.assertEqual(await self.call('session.create', name='study', request_id='once'), 'study')
        await self.call('session.create', name='different', request_id='once', fault=-32003)
        await self.call('shutdown')
        await self.exited()

    async def test_oversized_frame_terminates_cleanly(self):
        await self.spawn()
        self.child.stdin.write(b' ' * (MAX_FRAME + 1) + b'\n')
        self.assertEqual((await self.read())['error']['code'], -32600)
        await self.exited()

    async def test_events_approval_ack_and_restart(self):
        await self.online()
        (self.workspace / 'a.md').write_text('FILE_SECRET')
        self.release.set()
        sub = await self.call('events.subscribe', session='main', cursor=0)
        params = dict(session='main', text='read', request_id='one')
        task = await self.call('task.submit', **params)
        self.assertEqual(await self.call('task.submit', **params), task)
        await self.event('approval', 'WAITING')
        review = await self.call('approval.pending', session='main')
        decision = {k: review[k] for k in ('task_id', 'run_id', 'code')}
        await self.call('approval.resolve', session='main', **decision, allow='yes', fault=-32602)
        await self.call('approval.resolve', session='main', **decision, allow=True)
        delivery = await self.event('delivery', 'PENDING')
        snapshot = await self.call('runtime.snapshot', session='main')
        self.assertEqual(snapshot['pending_deliveries'], [delivery['delivery_id']])
        history = await self.call('session.history', session='main')
        self.assertEqual([x['content'] for x in history], ['read', '完成'])
        self.assertTrue(await self.call('delivery.ack', session='main', delivery_id=delivery['delivery_id']))
        await self.event('delivery', 'ACKED')
        self.assertTrue(await self.call('events.unsubscribe', **sub))
        seq = [e['seq'] for e in self.events]
        self.assertEqual(seq, sorted(set(seq)))
        await self.call('shutdown')
        await self.exited()
        await self.spawn()
        self.assertEqual(await self.call('task.submit', **params), task)
        await self.call('task.submit', session='main', request_id='one', text='different', fault=-32003)
        self.assertEqual(self.calls, 2)
        await self.call('shutdown')
        await self.exited()

    async def test_eof_interrupts_worker_and_steering_is_deduplicated(self):
        await self.online()
        await self.call('task.submit', session='main', request_id='a', text='run')
        await asyncio.wait_for(self.started.wait(), 3)
        for _ in range(2):
            result = await self.call('task.submit', session='main', request_id='b', mode='steer', text='extra')
            self.assertEqual(result['action'], 'steered')
        self.child.stdin.close()
        await self.exited()
        db = sqlite3.connect(self.db)
        self.addCleanup(db.close)
        self.assertEqual(db.execute('SELECT count(*) FROM inputs').fetchone(), (2,))
        self.assertEqual(db.execute('SELECT status,reason FROM run_heads_view').fetchone(),
                         ('INTERRUPTED', 'SYSTEM_SHUTDOWN'))

    async def test_lost_response_and_crash_recovery(self):
        await self.online()
        params = dict(session='main', request_id='lost', text='work')
        await self.send(request('task.submit', **params))
        await asyncio.wait_for(self.started.wait(), 3)
        self.child.kill()
        await self.child.wait()
        await self.spawn()
        result = await self.call('task.submit', **params)
        state = await self.call('task.get', session='main', task_id=result['task_id'])
        self.assertEqual(state['status'], 'INTERRUPTED')
        self.assertEqual(state['reason'], 'PROCESS_CRASH')
        self.assertEqual(self.calls, 1)
        self.release.set()
        sub = await self.call('events.subscribe', session='main', cursor=0)
        resumed = await self.call('task.resume', session='main', task_id=result['task_id'])
        self.assertNotEqual(resumed['run_id'], state['run_id'])
        await self.event('task', 'COMPLETED')
        self.assertTrue(await self.call('events.unsubscribe', **sub))
        self.assertEqual(self.calls, 2)
        await self.call('shutdown')
        await self.exited()

    async def test_upgrade_v12_and_keep_history(self):
        import storage
        from contextlib import closing
        with closing(sqlite3.connect(self.db)) as db, db:
            for migration in storage.MIGRATIONS[:12]:
                migration(db)
            db.execute('PRAGMA user_version=12')
            root = str(self.workspace.resolve())
            db.execute("INSERT INTO sessions(scope,name,active) VALUES(?,'main',1)", (root,))
            db.execute("INSERT INTO turns(root,name,q,a) VALUES(?,'main','old','kept')", (root,))
        await self.spawn()
        self.assertEqual((await self.call('session.history', session='main'))[-1]['content'], 'kept')
        await self.call('shutdown')
        await self.exited()
        with closing(sqlite3.connect(self.db)) as db:
            self.assertEqual(db.execute('PRAGMA user_version').fetchone(), (len(storage.MIGRATIONS),))
            self.assertEqual(db.execute('PRAGMA integrity_check').fetchone(), ('ok',))

    async def test_pause_resume_cancel_and_signal_shutdown(self):
        await self.online()
        await self.call('events.subscribe', session='main', cursor=0)
        task = await self.call('task.submit', session='main', text='wait', request_id='start')
        await asyncio.wait_for(self.started.wait(), 3)
        target = dict(session='main', task_id=task['task_id'])
        await self.call('task.pause', **target)
        await self.event('task', 'PAUSED')
        self.started.clear()
        await self.call('task.resume', **target, request_id='resume')
        await asyncio.wait_for(self.started.wait(), 3)
        await self.call('task.cancel', **target)
        await self.event('task', 'CANCELLED')
        self.assertEqual((await self.call('task.get', **target))['status'], 'CANCELLED')
        self.child.terminate()
        await self.exited()
