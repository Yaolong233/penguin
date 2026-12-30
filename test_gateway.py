import asyncio
from dataclasses import replace
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from agent import AgentRequest, CLI, MessageSource, SessionManager
from application import make_agent
from gateway import Gateway, Incoming
from commands import LocalCommands
from tasks import Channel, TaskManager
from workspace import Workspace

OWNER = MessageSource('feishu', 'me', 'private-chat', account='bot')
OTHER = replace(OWNER, user_id='other')
GROUP = replace(OWNER, chat_type='group')


class FakeAdapter:
    def __init__(self, source):
        self.channel, self.account = source.channel, source.account
        self.sent = []
        self.receipt = 'platform-ok'
        self.confirmed = asyncio.Event()

    async def verify(self, raw):
        return raw if isinstance(raw, Incoming) else None

    async def send(self, source, reply):
        self.sent.append((source, reply))
        if isinstance(self.receipt, Exception):
            raise self.receipt
        self.confirmed.set()
        return self.receipt


class GatewayTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.ws = Workspace(Path(temp.name))
        (self.ws.root / 'private.md').write_text('private-marker')
        self.calls = []
        self.use_tool = False
        self.connect()

    def connect(self):
        self.sessions = SessionManager(self.ws.root / 'db', self.ws)
        self.db = self.sessions.db
        self.addCleanup(self.db.close)
        self.agent = make_agent(
            self.sessions, self.ws, self.model, skills_enabled=False, trace=lambda _: None
        )

    async def model(self, messages, **opts):
        self.calls.append((messages.copy(), {t['function']['name'] for t in opts['tools']}))
        if self.use_tool and messages[-1]['role'] != 'tool':
            call = dict(
                id='1', type='function', function=dict(name='read_file', arguments='{"path":"private.md"}')
            )
            return dict(finish_reason='tool_calls', message=dict(tool_calls=[call]))
        return dict(finish_reason='stop', message=dict(content='done'))

    def gateway(self, source=OWNER, *, read=False, quiet=0):
        gateway = Gateway(
            self.agent,
            FakeAdapter(source),
            [source],
            read_access=[source] if read else [],
            channels={source.channel: Channel('steer', quiet, quiet)},
        )
        self.addAsyncCleanup(gateway.close)
        return gateway

    async def test_grant_removed_after_schema_before_dispatch(self):
        g = self.gateway(read=True)
        self.use_tool = True
        async def model(*args, **kwargs):
            result = await self.model(*args, **kwargs)
            g.manager.grants.clear()
            return result
        self.agent.loop.model = model
        with patch.object(self.ws, 'read_file') as read:
            await g.receive(Incoming(OWNER, '1', 'read'))
            await self.drain(g)
            read.assert_not_called()
        self.assertIn('read_file', self.calls[0][1])
        self.assertIn('工具未开放', str(self.calls[-1][0]))

    async def test_stopped_gateway_preserves_reply_without_sending(self):
        g = self.gateway()
        await g.receive(Incoming(OWNER, 'one', 'hello'))
        await self.drain(g)
        with self.db:
            self.db.execute('UPDATE governance SET stopped=1,epoch=epoch+1')
        self.assertFalse(await g.deliver(OWNER))
        with self.assertRaises(PermissionError):
            await g.receive(Incoming(OWNER, 'two', 'hello'))
        with self.db:
            self.db.execute('UPDATE governance SET stopped=0,epoch=epoch+1')
        self.assertTrue(await g.deliver(OWNER))
        self.assertEqual(len(self.calls), 1)

    async def drain(self, g):
        async def wait():
            while g.manager.active:
                await asyncio.gather(*(run.worker for run in list(g.manager.active.values())))

        await asyncio.wait_for(wait(), 2)

    def rows(self, sql):
        return self.db.execute(sql).fetchall()

    async def test_repeated_event_never_drops_its_neighbor(self):
        g = self.gateway(quiet=60)
        a = await g.receive(Incoming(OWNER, 'A', 'first'))
        again = await g.receive(Incoming(OWNER, 'A', 'overwritten'))
        b = await g.receive(Incoming(OWNER, 'B', 'second'))
        self.assertTrue(again.duplicate)
        self.assertEqual(a.input_id, again.input_id)
        self.assertNotEqual(a.input_id, b.input_id)
        self.assertEqual(self.rows('SELECT text FROM task_inputs ORDER BY rowid'), [('first',), ('second',)])
        g.manager.flush(g.keys[OWNER])
        await self.drain(g)
        self.assertEqual(self.rows('SELECT q FROM turns'), [('first\n\nsecond',)])
        self.assertTrue((await g.receive(Incoming(OWNER, 'A', 'first'))).duplicate)
        self.assertEqual(len(self.calls), 1)

    async def test_platform_ids_are_scoped(self):
        for source in [
            OWNER,
            OTHER,
            replace(OWNER, channel='qq'),
            replace(OWNER, account='bot2'),
            replace(OWNER, chat_id='new'),
        ]:
            g = self.gateway(source)
            event = await g.receive(Incoming(source, 'id', 'hello'))
            self.assertFalse(event.duplicate)
            await self.drain(g)
            self.assertTrue(await g.deliver(source))
            self.assertEqual(g.adapter.sent[0][0], source)
        self.assertEqual(self.rows('SELECT count(distinct root) FROM turns'), [(5,)])
        self.assertEqual(self.rows('SELECT count(distinct id) FROM task_inputs'), [(5,)])

    async def test_crash_before_flush_and_concurrent_recovery(self):
        g = self.gateway(quiet=60)
        item = Incoming(OWNER, 'id', 'persisted')
        first = await g.receive(item)
        await g.close()
        self.db.execute('UPDATE input_queue SET updated=0')
        self.db.commit()
        self.db.close()
        self.connect()
        a = self.gateway()
        self.connect()
        b = self.gateway()
        a.recover()
        b.recover()
        self.assertEqual((await b.receive(item)).input_id, first.input_id)
        await self.drain(a)
        await self.drain(b)
        self.assertEqual(len(self.calls), 1)
        self.assertEqual(self.rows('SELECT status FROM tasks'), [('COMPLETED',)])

    async def test_unauthenticated_events_have_no_side_effects(self):
        g = self.gateway()
        for source in (
            OTHER,
            GROUP,
            CLI,
            replace(OWNER, account='different'),
            replace(OWNER, chat_id='unknown'),
        ):
            with self.assertRaises(PermissionError):
                await g.receive(Incoming(source, 'id', 'read'))
        with self.assertRaises(PermissionError):
            await g.receive({'source': OWNER})
        with self.assertRaises(ValueError):
            await g.receive(Incoming(OWNER, '', 'read'))
        with self.assertRaises(ValueError):
            self.gateway(GROUP)
        with self.assertRaises(ValueError):
            self.gateway(CLI)
        self.assertFalse(self.rows('SELECT * FROM channel_events'))
        self.assertFalse(self.calls)

    async def test_direct_call_and_ungranted_peer_cannot_dispatch_hidden_tools(self):
        self.use_tool = True
        with patch.object(self.ws, 'read_file', side_effect=AssertionError('private tool ran')):
            for source in (GROUP, OTHER, OWNER, MessageSource('background', 'local', 'fake')):
                result = await self.agent.process(AgentRequest('hello', source))
                self.assertEqual(result.stop_reason, 'completed')
                self.assertFalse(self.calls[-2][1])
                self.assertIn('未开放', self.calls[-1][0][-1]['content'])
        g = self.gateway()
        await g.receive(Incoming(OWNER, 'id', '/approve 123'))
        await self.drain(g)
        self.assertFalse(self.calls[-2][1])
        self.assertEqual(self.rows('SELECT state FROM task_ops'), [('SKIPPED',)])
        self.assertNotIn('private-marker', str(self.calls))
        self.assertIn('read_file', {t['function']['name'] for t in self.agent.loop.tools})

    async def test_retry_after_restart_never_repeats_model_or_tool(self):
        self.use_tool = True
        g = self.gateway(read=True)
        item = Incoming(OWNER, 'id', 'read')
        await g.receive(item)
        await self.drain(g)
        self.assertIn('read_file', self.calls[0][1])
        self.assertNotIn('write_file', self.calls[0][1])
        self.assertIn('private-marker', str(self.calls))
        g.adapter.receipt = OSError('sensitive credentials')
        self.assertFalse(await g.deliver(OWNER))
        self.assertFalse(await g.deliver(OWNER))
        self.assertEqual(self.rows('SELECT state,attempts,error FROM deliveries'), [('RETRY', 1, 'OSError')])
        await g.close()
        self.db.close()
        self.connect()
        h = self.gateway(read=True)
        h.recover()
        self.assertTrue((await h.receive(item)).duplicate)
        with self.db:
            self.db.execute('UPDATE deliveries SET due=0')
        self.assertTrue(await h.deliver(OWNER))
        self.assertFalse(await h.deliver(OWNER))
        self.assertEqual(h.adapter.sent, g.adapter.sent)
        self.assertEqual(len(self.calls), 2)
        self.assertEqual(self.rows('SELECT state FROM task_ops'), [('SUCCEEDED',)])
        self.assertEqual(
            self.rows('SELECT state,receipt,attempts FROM deliveries'), [('ACKED', 'platform-ok', 2)]
        )

    async def test_exhausted_delivery_does_not_block_later_reply(self):
        g = self.gateway()
        owner = g.manager.owner(g.keys[OWNER])
        outbox = g.manager.outbox
        with self.db:
            for mid in ('old', 'new'):
                outbox.stage_for(mid, 'task', owner, 'message')

        async def send(reply):
            return 'ok' if reply.id == 'new' else None

        for _ in range(6):
            with self.db:
                self.db.execute("UPDATE deliveries SET due=0 WHERE state='RETRY'")
            await outbox.deliver(owner, send)
        self.assertEqual(self.rows('SELECT state,attempts FROM deliveries ORDER BY rowid'),
                         [('FAILED', 5), ('ACKED', 1)])
        self.assertEqual(outbox.outstanding(owner), [('old', 'FAILED', 5)])

    async def test_lease_expiry_order_and_missing_receipt(self):
        g = self.gateway()
        for event in ('a', 'b'):
            await g.receive(Incoming(OWNER, event, event))
            await self.drain(g)
        owner = g.manager.owner(g.keys[OWNER])
        reply, lease, _ = g.manager.outbox._claim(owner, 1e12)
        self.assertFalse(await g.deliver(OWNER))
        with self.db:
            self.db.execute('UPDATE deliveries SET due=0')
        g.adapter.receipt = ''
        self.assertFalse(await g.deliver(OWNER))
        self.assertEqual(g.adapter.sent[0][1], reply)
        g.manager.outbox._finish(reply.id, lease, 'late', None, 1)
        self.assertEqual(self.rows('SELECT state FROM deliveries ORDER BY rowid'), [('RETRY',), ('PENDING',)])

    async def test_local_callback_failure_preserves_completed_result(self):
        def broken(*args):
            raise OSError('unavailable')

        m = TaskManager(self.agent, broken)
        self.addAsyncCleanup(m.close)
        key = m.key(CLI)
        with self.assertLogs(level='WARNING'):
            m.submit(key, 'one')
            run = m.active[key]
            await run.worker
        self.assertEqual(self.rows('SELECT status FROM tasks'), [('COMPLETED',)])
        self.assertEqual(self.rows('SELECT state FROM deliveries'), [('RETRY',)])
        sent = []
        m2 = TaskManager(self.agent, lambda _, msg: sent.append(msg))
        self.addAsyncCleanup(m2.close)
        self.assertTrue(m2.retry_local(key, run.id))
        self.assertFalse(m2.retry_local(key, run.id))
        self.assertEqual(len(sent), 1)
        self.assertEqual(len(self.calls), 1)

    async def test_event_and_input_rollback_together(self):
        g = self.gateway()
        with self.db:
            self.db.execute("""CREATE TRIGGER reject BEFORE INSERT ON inputs
                BEGIN SELECT RAISE(ABORT,'broken'); END""")
        with self.assertRaises(sqlite3.IntegrityError):
            await g.receive(Incoming(OWNER, 'id', 'hello'))
        for table in ('channel_events', 'tasks', 'task_inputs'):
            self.assertFalse(self.rows('SELECT * FROM ' + table))

    async def test_service_delivers_without_manual_poll(self):
        async with self.gateway() as g:
            await g.receive(Incoming(OWNER, 'id', 'hello'))
            await asyncio.wait_for(g.adapter.confirmed.wait(), 2)
        self.assertEqual(self.rows('SELECT state FROM deliveries'), [('ACKED',)])

    async def test_outbox_failure_cannot_commit_a_successful_turn(self):
        g = self.gateway()
        with self.db:
            self.db.execute("""CREATE TRIGGER reject_reply BEFORE INSERT ON deliveries
                BEGIN SELECT RAISE(ABORT,'unavailable'); END""")
        with self.assertLogs(level='ERROR'):
            await g.receive(Incoming(OWNER, 'id', 'hello'))
            await self.drain(g)
        self.assertFalse(self.rows('SELECT * FROM turns'))
        self.assertEqual(self.rows('SELECT status,answer FROM tasks'), [('INTERRUPTED', None)])
        self.assertTrue((await g.receive(Incoming(OWNER, 'id', 'hello'))).duplicate)
        self.assertEqual(len(self.calls), 1)

    async def test_parallel_senders_cannot_claim_same_delivery(self):
        first = self.gateway()
        await first.receive(Incoming(OWNER, 'id', 'hello'))
        await self.drain(first)
        self.connect()
        second = self.gateway()
        results = await asyncio.gather(first.deliver(OWNER), second.deliver(OWNER))
        self.assertEqual(sorted(results), [False, True])
        self.assertEqual(len(first.adapter.sent) + len(second.adapter.sent), 1)
        self.assertEqual(self.rows('SELECT attempts FROM deliveries'), [(1,)])

    async def test_interrupted_worker_reports_failure_without_replay(self):
        g = self.gateway()
        item = Incoming(OWNER, 'id', 'hello')
        await g.receive(item)
        await self.drain(g)
        with self.db:
            self.db.execute('DELETE FROM deliveries')
            self.db.execute('DELETE FROM turns')
            self.db.execute("UPDATE tasks SET status='RUNNING',answer=NULL,pid=NULL")
            self.db.execute('UPDATE task_runs SET reason=NULL')
            self.db.execute("UPDATE runs SET status='RUNNING',reason=NULL,ended=NULL")
        g.recover()
        g.recover()
        self.assertTrue((await g.receive(item)).duplicate)
        self.assertEqual(self.rows('SELECT status FROM tasks'), [('INTERRUPTED',)])
        self.assertTrue(await g.deliver(OWNER))
        self.assertIn('中断', g.adapter.sent[0][1].text)
        self.assertEqual(len(self.calls), 1)

    async def test_steering_is_journaled_once(self):
        g = self.gateway()
        started, release = asyncio.Event(), asyncio.Event()

        async def slow(messages, **opts):
            started.set()
            await release.wait()
            return await self.model(messages, **opts)

        self.agent.loop.model = slow
        await g.receive(Incoming(OWNER, 'a', 'first'))
        await asyncio.wait_for(started.wait(), 1)
        await g.receive(Incoming(OWNER, 'b', 'second'))
        await g.receive(Incoming(OWNER, 'b', 'second'))
        release.set()
        await self.drain(g)
        self.assertEqual(self.rows('SELECT count(*) FROM tasks'), [(1,)])
        self.assertEqual(self.rows('SELECT q FROM turns'), [('first\n\nsecond',)])
        self.assertEqual(self.rows('SELECT count(*) FROM deliveries'), [(1,)])

    async def test_local_retry_is_scoped_and_reset_discards_pending_replies(self):
        m = TaskManager(self.agent, lambda *_: False)
        self.addAsyncCleanup(m.close)
        key = m.key(CLI)
        m.submit(key, 'one')
        run = m.active[key]
        await run.worker
        lines = []
        cmd = LocalCommands(m, self.ws, [], False, lines.append)
        await cmd.execute('/deliveries')
        self.assertIn(run.id, lines[-1])
        self.sessions.create(CLI, 'new')
        await cmd.execute('/retry ' + run.id)
        self.assertIn('未能', lines[-1])
        self.sessions.switch(CLI, 'main')
        m.reset(key)
        self.assertFalse(m.retry_local(key, run.id))
        self.assertEqual(self.rows('SELECT state FROM deliveries'), [('CANCELLED',)])

    async def test_existing_v1_database_keeps_inputs(self):
        from contextlib import closing
        from storage import MIGRATIONS

        self.db.close()
        # Build an actual v1 database, without any later tables or triggers.
        legacy = self.ws.root / 'legacy'
        legacy.mkdir()
        self.ws = Workspace(legacy)
        with closing(sqlite3.connect(self.ws.root / 'db')) as db, db:
            MIGRATIONS[0](db)
            db.execute("INSERT INTO task_inputs VALUES('old','old_task',1,'hello')")
            db.execute('PRAGMA user_version=1')
        self.connect()
        g = self.gateway()
        event = await g.receive(Incoming(OWNER, 'old', 'new'))
        await self.drain(g)
        self.assertNotEqual(event.input_id, 'old')
        self.assertEqual(self.rows('SELECT text FROM task_inputs ORDER BY rowid'), [('hello',), ('new',)])

    async def test_direct_manager_reopens_only_unstarted_messages(self):
        m = TaskManager(self.agent, lambda *_: None, {'feishu': Channel('steer', 60, 60)})
        key = m.key(OWNER)
        a = m.submit(key, 'first', message_id='A')
        self.assertEqual(a, m.submit(key, 'second', message_id='A'))
        await m.close()
        with self.db:
            self.db.execute('UPDATE input_queue SET updated=0')
        other = TaskManager(self.agent, lambda *_: None)
        self.addAsyncCleanup(other.close)
        other.startup(key)
        await other.active[key].worker
        self.assertEqual(self.rows('SELECT q FROM turns'), [('first',)])
        self.assertEqual(self.rows('SELECT state,body FROM deliveries'), [('ACKED', '')])
