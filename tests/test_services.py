import asyncio
import sqlite3
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import run_store
from agent import CLI, SessionManager
from application import make_agent
from services import LocalService, SnapshotRequired
from storage import transaction
from session_runtime import SubmissionConflict
from run_manager import RunManager
from workspace import Workspace


class LocalServiceTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.release = asyncio.Event()
        self.started = asyncio.Event()
        self.manager, self.service = self.open()
        self.key = self.manager.key(CLI)
        self.db = self.manager.db

    def open(self, **options):
        ws = Workspace(self.root)
        sessions = SessionManager(self.root / 'test.db', ws)
        self.addCleanup(sessions.db.close)
        agent = make_agent(sessions, ws, self.model, config_dir=self.root, trace=lambda _: None,
                           require_approval=['read_file'])
        manager = RunManager(agent, lambda *_: True, **options)
        self.addAsyncCleanup(manager.close)
        return manager, LocalService(manager, online=True)

    async def model(self, messages, **kwargs):
        self.started.set()
        await self.release.wait()
        if messages[-1]['content'].endswith('read') and messages[-1]['role'] == 'user':
            call = dict(id='1', type='function', function=dict(name='read_file', arguments='{"path":"a.md"}'))
            return dict(finish_reason='tool_calls', message=dict(tool_calls=[call], reasoning_content='PRIVATE'))
        return dict(finish_reason='stop', message=dict(content='done'))

    async def test_legacy_identity_explicit_session_and_offline(self):
        s = self.service
        self.manager.sessions.save(CLI, 'main', 'question', 'answer')
        self.assertEqual(s.create_session('other'), 'other')
        self.assertEqual(s.list_sessions(), ['main', 'other'])
        self.assertEqual(s.history('main')[-1]['content'], 'answer')
        self.assertEqual(s.current_session(), 'other')
        self.assertEqual(s.switch_session('main'), 'main')
        with self.assertRaises(ValueError):
            s.snapshot(None)
        with self.assertRaises(ValueError):
            LocalService(self.manager, online=False).submit('main', 'no')
        with self.assertRaises(PermissionError):
            self.open(remote=True)
        self.assertFalse(s.snapshot('main').runs)

    async def test_controls_target_one_task_and_keep_cli_compatible(self):
        s = self.service
        task = s.submit('main', 'start')
        self.assertEqual(task.action, 'started')
        await asyncio.wait_for(self.started.wait(), 2)
        run = self.manager.active[self.key]
        self.assertEqual(s.submit('main', 'change', mode='steer').task_id, task.task_id)
        queued = s.submit('main', 'next', mode='queue')
        self.assertEqual(queued.action, 'queued')
        self.assertEqual(s.cancel('main', queued.task_id).status, 'CANCELLED')
        with self.assertRaises(ValueError):
            s.cancel('main', 'all')
        self.assertEqual(s.pause('main', task.task_id).status, 'PAUSING')
        await run.worker
        self.assertIn('PAUSED', self.manager.control(self.key, '/status'))
        state = s.resume('main', task.task_id)
        self.assertTrue(state.owned_here)
        self.assertNotEqual(run.id, state.run_id)
        worker = self.manager.active[self.key].worker
        s.cancel('main', task.task_id)
        await worker
        self.assertEqual(s.task('main', task.task_id).status, 'CANCELLED')

    async def test_foreign_owner_and_session_cannot_control_or_read(self):
        s = self.service
        task = s.submit('main', 'private').task_id
        _, peer = self.open()
        self.assertFalse(peer.task('main', task).owned_here)
        with self.assertRaises(ValueError):
            peer.pause('main', task)
        with self.assertRaises(ValueError):
            peer.submit('main', 'conflict')
        s.create_session('other')
        self.assertFalse(s.events_after('other', 0)[1])
        self.assertFalse(s.snapshot('other').runs)
        with self.assertRaises(ValueError):
            s.task('other', task)
        with self.assertRaises(ValueError):
            s.cancel('other', task)
        self.assertEqual(s.task('main', task).status, 'RUNNING')

    async def test_background_result_is_owned_by_attempt(self):
        s = self.service
        uid = s.start_background('main', 'work')
        await self.started.wait()
        worker = self.manager.jobs[uid].worker
        s.pause_run('main', uid)
        await worker
        resumed = s.resume_run('main', uid)
        self.release.set()
        await self.manager.jobs[resumed].worker
        self.assertEqual(s.background_result('main', uid), ('PAUSED', None))
        self.assertEqual(s.background_result('main', resumed), ('COMPLETED', 'done'))
        s.create_session('other')
        with self.assertRaises(ValueError):
            s.background_result('other', resumed)

    async def test_failed_background_start_is_atomic(self):
        self.db.execute("""CREATE TEMP TRIGGER reject_job BEFORE UPDATE OF ceiling_json ON runs
                           BEGIN SELECT RAISE(ABORT, 'reject'); END""")
        with self.assertRaises(sqlite3.IntegrityError):
            self.service.start_background('main', 'work')
        for table in ('inputs', 'runs', 'input_queue', 'background_runs'):
            self.assertIsNone(self.db.execute(f'SELECT 1 FROM {table}').fetchone())
        self.assertFalse(self.manager.jobs)

    async def test_background_task_from_cli(self):
        self.manager.control(self.key, '/bg', 'work')
        job, = self.service.snapshot('main', legacy=True).tasks
        self.assertEqual(job.kind, 'background')
        record = run_store.get(self.db, self.manager.owner(self.key), job.run_id)
        self.assertEqual(record.mode, 'background')
        worker = self.manager.jobs[job.run_id].worker
        self.service.pause('main', job.task_id)
        await worker
        self.assertEqual(self.service.cancel('main', job.task_id).status, 'CANCELLED')

    async def test_snapshot_replay_and_approval(self):
        s = self.service
        (self.root / 'a.md').write_text('sensitive')
        self.release.set()
        cursor = s.snapshot('main').cursor
        task = s.submit('main', 'read').task_id
        run = self.manager.active[self.key]
        stream = s.watch('main', cursor)
        async def pending():
            async for event in stream:
                if event.kind == 'approval' and event.state == 'WAITING':
                    return s.snapshot('main').approval

        review = await asyncio.wait_for(pending(), 1)
        self.assertIn('a.md', review.preview)
        self.assertEqual(review.run_id, run.id)
        self.assertFalse(hasattr(review, 'task_id'))
        self.assertEqual(s.pending_approval('main', legacy=True).task_id, task)
        for uid, code, allow in [('wrong', review.code, True), (run.id, 'wrong', True),
                                 (run.id, review.code, 'false')]:
            with self.assertRaises(ValueError):
                s.resolve_approval('main', task, uid, code, allow=allow)
        s.resolve_approval('main', task, run.id, review.code, allow=True)
        with self.assertRaises(ValueError):
            s.resolve_approval('main', task, run.id, review.code, allow=True)
        await run.worker
        await stream.aclose()
        high, events = s.events_after('main', cursor)
        self.assertTrue(any(e.kind == 'tool' and e.state == 'SUCCEEDED' for e in events))
        self.assertEqual(high, s.snapshot('main').cursor)
        self.assertFalse(s.events_after('main', high)[1])
        self.assertEqual([m['content'] for m in s.history('main')], ['read', 'done'])
        for secret in ['PRIVATE', 'sensitive', 'a.md', review.code]:
            self.assertNotIn(secret, repr(events))
        self.manager.reset(self.key)
        self.assertFalse(s.events_after('main', cursor)[1])
        self.assertFalse(s.snapshot('main').runs)

    async def test_rollback_paging_and_pruning(self):
        s = self.service
        task = s.submit('main', 'work').task_id
        cursor = s.snapshot('main').cursor
        query = "INSERT INTO run_events(root,kind,state) VALUES(?,'phase','THINKING')"
        with self.assertRaises(RuntimeError), transaction(self.db):
            self.db.execute(query, (task,))
            raise RuntimeError
        self.assertEqual(s.events_after('main', cursor), (cursor, ()))
        with self.db:
            self.db.executemany(query, [(task,)] * 257)
        page, events = s.events_after('main', cursor)
        self.assertEqual(len(events), 256)
        high, tail = s.events_after('main', page)
        self.assertEqual(len(tail), 1)
        with self.db:
            self.db.execute('DELETE FROM run_events')
        with self.assertRaises(SnapshotRequired):
            s.events_after('main', page)
        self.assertEqual(s.snapshot('main').cursor, high)

    async def test_multiple_watchers_and_rejected_read(self):
        s = self.service
        (self.root / 'a.md').write_text('secret')
        cursor = s.snapshot('main').cursor
        streams = [s.watch('main', cursor) for _ in range(2)]
        waits = [asyncio.create_task(anext(stream)) for stream in streams]
        await asyncio.sleep(0)
        task = s.submit('main', 'read').task_id
        first, second = await asyncio.wait_for(asyncio.gather(*waits), 1)
        self.assertEqual(first, second)
        self.release.set()
        async def review():
            async for event in streams[0]:
                if event.kind == 'approval' and event.state == 'WAITING':
                    return s.pending_approval('main')

        pending = await asyncio.wait_for(review(), 1)
        run = self.manager.active[self.key]
        s.resolve_approval('main', task, run.id, pending.code, allow=False)
        await run.worker
        self.assertIsNone(s.pending_approval('main'))
        events = s.events_after('main', cursor)[1]
        self.assertIn(('approval', 'REJECTED'), [(e.kind, e.state) for e in events])
        self.assertNotIn(('tool', 'SUCCEEDED'), [(e.kind, e.state) for e in events])
        for stream in streams:
            await stream.aclose()

    async def test_invalid_modes_and_emergency_stop(self):
        s = self.service
        for mode in ('steer', 'bad'):
            with self.assertRaises(ValueError):
                s.submit('main', 'test', mode=mode)
        with self.db:
            self.db.execute('UPDATE governance SET stopped=1')
        with self.assertRaises(ValueError):
            s.submit('main', 'test')
        self.assertFalse(s.snapshot('main').runs)

    async def test_submission_receipt_rolls_back_with_claim_and_steer(self):
        s = self.service
        self.db.execute("""CREATE TEMP TRIGGER fail_receipt BEFORE INSERT ON local_submissions
            BEGIN SELECT RAISE(ABORT,'test failure'); END""")
        with self.assertRaises(sqlite3.IntegrityError):
            s.submit('main', 'work', request_id='first')
        self.assertFalse(s.snapshot('main').runs)
        self.assertFalse(self.manager.active)
        self.assertFalse(self.db.execute('SELECT 1 FROM runs').fetchone())
        self.manager.submit(self.key, 'cli')
        run = self.manager.active[self.key]
        with self.assertRaises(sqlite3.IntegrityError):
            s.submit('main', 'extra', mode='steer', request_id='second')
        self.assertFalse(run.waiting)
        self.assertEqual(run.inputs(), 'cli')

    async def test_submit_deduplicates_across_connections_and_reset(self):
        s = self.service
        _, peer = self.open()
        params = dict(session='main', text='work', request_id='once')
        receipt = s.submit(**params)
        self.assertEqual(peer.submit(**params), receipt)
        with self.assertRaises(SubmissionConflict):
            peer.submit(**params, mode='queue')
        queued = s.submit('main', 'next', mode='queue', request_id='next')
        self.assertEqual(peer.submit('main', 'next', mode='queue', request_id='next'), queued)
        self.assertEqual(len(s.snapshot('main').runs), 1)
        self.assertEqual(len(s.snapshot('main').pending_inputs), 1)
        self.release.set()
        while self.manager.active:
            await asyncio.wait_for(self.manager.active[self.key].worker, 2)
        self.manager.reset(self.key)
        with self.assertRaises(SubmissionConflict):
            s.submit(**params)
        self.assertFalse(s.snapshot('main').runs)

    async def test_queue_claim_and_replay_commit_one_turn_per_input(self):
        s = self.service
        first = s.submit('main', 'first', request_id='one')
        active = self.manager.active[self.key]
        params = dict(session='main', text='second', mode='queue', request_id='two')
        queued = s.submit(**params)
        self.assertEqual(queued.action, 'queued')
        self.assertIsNone(s.task('main', queued.task_id).run_id)
        self.release.set()
        async def drain():
            while self.key in self.manager.active:
                await self.manager.active[self.key].worker
        await asyncio.wait_for(drain(), 3)
        second = s.task('main', queued.task_id)
        self.assertTrue(second.run_id)
        self.assertNotEqual(active.id, second.run_id)
        self.assertEqual(s.task('main', first.task_id).run_id, active.id)
        self.assertEqual(self.db.execute('SELECT count(*) FROM runs').fetchone()[0], 2)
        self.assertIsNone(run_store.get(self.db, self.manager.owner(self.key), second.run_id).resumed_from)
        _, peer = self.open()
        self.assertEqual(peer.submit(**params), queued)
        self.assertFalse(peer.task('main', queued.task_id).owned_here)
        self.assertEqual([m['content'] for m in peer.history('main')], ['first', 'done', 'second', 'done'])

    async def test_same_request_id_in_two_sessions_is_independent(self):
        s = self.service
        s.create_session('other')
        main = s.submit('main', 'alpha', request_id='shared')
        other = s.submit('other', 'beta', request_id='shared')
        run = self.manager.active[self.key]
        peer = self.manager.active[self.manager.key(CLI, 'other')]
        self.assertNotEqual(run.id, peer.id)
        s.cancel('main', main.task_id)
        await asyncio.wait_for(run.worker, 2)
        self.assertTrue(s.task('other', other.task_id).owned_here)
        self.release.set()
        await asyncio.wait_for(peer.worker, 2)
        self.assertFalse(s.history('main'))
        self.assertEqual([m['content'] for m in s.history('other')], ['beta', 'done'])

    async def test_resume_has_one_owner_and_replay_does_not_restart(self):
        s = self.service
        params = dict(session='main', text='original', request_id='initial')
        receipt = s.submit(**params)
        initial = self.manager.active[self.key]
        await asyncio.wait_for(self.started.wait(), 2)
        s.pause('main', receipt.task_id)
        await asyncio.wait_for(initial.worker, 2)
        self.assertFalse(s.history('main'))
        manager, peer = self.open()
        resumed = peer.resume('main', receipt.task_id)
        self.assertNotEqual(initial.id, resumed.run_id)
        with self.assertRaises(ValueError):
            s.resume('main', receipt.task_id)
        self.assertEqual(s.submit(**params), receipt)
        self.assertFalse(self.manager.active)
        self.assertEqual(s.task('main', receipt.task_id).run_id, resumed.run_id)
        self.release.set()
        await asyncio.wait_for(manager.active[self.key].worker, 2)
        self.assertEqual([m['content'] for m in s.history('main')], ['original', 'done'])
        owner = self.manager.owner(self.key)
        paused = run_store.get(self.db, owner, initial.id)
        finished = run_store.get(self.db, owner, resumed.run_id)
        self.assertEqual((paused.status, paused.reason), ('PAUSED', 'USER_PAUSE'))
        self.assertEqual((finished.status, finished.resumed_from), ('COMPLETED', initial.id))
        for record in (paused, finished):
            self.assertIsNotNone(record.ended)
            self.assertIsNone(record.pid)
            self.assertEqual((record.elapsed, record.calls, record.tokens, record.result_key),
                             self.db.execute('SELECT elapsed,calls,tokens,result_key FROM runs WHERE id=?',
                                             (record.id,)).fetchone())

    async def test_withdraw_and_replay_queued_input_without_execution(self):
        s = self.service
        s.submit('main', 'first')
        run = self.manager.active[self.key]
        cursor = s.snapshot('main').cursor
        params = dict(session='main', text='later', mode='queue', request_id='q')
        queued = s.submit(**params)
        self.assertEqual(self.db.execute('SELECT count(*) FROM run_heads_view').fetchone()[0], 1)
        self.assertEqual(self.db.execute('SELECT count(*) FROM runs').fetchone()[0], 1)
        self.assertEqual(self.db.execute('SELECT mode,run_id FROM inputs WHERE batch_id=?',
                                         (queued.task_id,)).fetchone(), ('queue', None))
        self.assertEqual(s.cancel('main', queued.task_id).status, 'CANCELLED')
        self.assertEqual(s.submit(**params), queued)
        self.assertEqual([e.state for e in s.events_after('main', cursor)[1]
                          if e.timeline_id == queued.task_id], ['PENDING', 'CANCELLED'])
        self.release.set()
        await asyncio.wait_for(run.worker, 2)
        self.assertFalse(self.manager.active)
        self.assertEqual([m['content'] for m in s.history('main')], ['first', 'done'])
        self.manager.reset(self.key)
        with self.assertRaises(SubmissionConflict):
            s.submit(**params)

    async def test_claim_failure_preserves_held_input_and_retries_once(self):
        s = self.service
        s.submit('main', 'start')
        run = self.manager.active[self.key]
        queued = s.submit('main', 'later', mode='queue', request_id='retry')
        self.manager.hold(self.key, True)
        self.release.set()
        await asyncio.wait_for(run.worker, 2)
        self.db.execute("""CREATE TEMP TRIGGER fail_compat BEFORE UPDATE OF run_id ON inputs
                           BEGIN SELECT RAISE(ABORT,'fault'); END""")
        with self.assertRaises(sqlite3.IntegrityError):
            self.manager.control(self.key, '/queue', 'resume')
        self.assertFalse(self.manager.active)
        self.assertEqual(s.task('main', queued.task_id).status, 'PENDING')
        self.assertEqual(self.db.execute('SELECT count(*) FROM runs').fetchone()[0], 1)
        self.assertIsNone(self.db.execute('SELECT run_id FROM inputs WHERE batch_id=?',
                                          (queued.task_id,)).fetchone()[0])
        self.db.execute('DROP TRIGGER fail_compat')
        self.manager.control(self.key, '/queue', 'resume')
        claimed = self.manager.active[self.key]
        await asyncio.wait_for(claimed.worker, 2)
        self.assertEqual(self.db.execute('SELECT run_id FROM inputs WHERE batch_id=?',
                                         (queued.task_id,)).fetchone(), (claimed.id,))
        self.assertEqual([m['content'] for m in s.history('main')], ['start', 'done', 'later', 'done'])

    async def test_steer_replay_binds_only_once_to_receiving_run(self):
        s = self.service
        s.submit('main', 'first')
        run = self.manager.active[self.key]
        params = dict(session='main', text='more', mode='steer', request_id='steer')
        receipt = s.submit(**params)
        self.assertEqual(s.submit(**params), receipt)
        self.assertEqual(self.db.execute('SELECT text,run_id FROM inputs ORDER BY rowid').fetchall(),
                         [('first', run.id), ('more', run.id)])
        self.release.set()
        await asyncio.wait_for(run.worker, 2)
        self.assertEqual(s.submit(**params), receipt)
        self.assertFalse(self.manager.active)
        with self.assertRaises(ValueError):
            s.submit('main', 'stale', mode='steer', request_id='stale')

    async def paused_run(self):
        self.service.submit('main', 'pause me')
        run = self.manager.active[self.key]
        await asyncio.wait_for(self.started.wait(), 2)
        self.service.pause_run('main', run.id)
        await asyncio.wait_for(run.worker, 2)
        return run.id

    async def test_checkpoint_rollback_restore_and_stale_controls(self):
        uid = await self.paused_run()
        s = self.service
        self.db.execute("""CREATE TEMP TRIGGER fail_link BEFORE UPDATE OF ceiling_json ON runs
                           BEGIN SELECT RAISE(ABORT,'fault'); END""")
        with self.assertRaises(sqlite3.IntegrityError):
            s.resume_run('main', uid)
        self.assertFalse(self.manager.active)
        self.assertEqual(self.db.execute('SELECT consumed_by FROM run_checkpoints').fetchone(), (None,))
        self.db.execute('DROP TRIGGER fail_link')
        new = s.resume_run('main', uid)
        self.assertNotEqual(new, uid)
        self.assertEqual(self.db.execute('SELECT consumed_by FROM run_checkpoints').fetchone(), (new,))
        _, other = self.open()
        for control in (other.resume_run, s.cancel_run, s.pause_run, s.retry_run):
            with self.assertRaises(ValueError):
                control('main', uid)
        self.assertIsNone(self.manager.active[self.key].requested)
        self.release.set()
        await self.manager.active[self.key].worker
        self.assertEqual([m['content'] for m in s.history('main')], ['pause me', 'done'])

    async def test_abandon_checkpoint_keeps_original_pause_and_revokes_replay(self):
        uid = await self.paused_run()
        s = self.service
        s.create_session('elsewhere')
        with self.assertRaises(ValueError):
            s.cancel_run('elsewhere', uid)
        cursor = s.snapshot('main').cursor
        with self.assertRaisesRegex(RuntimeError, 'rollback'):
            with transaction(self.db, immediate=True):
                self.db.execute('UPDATE run_checkpoints SET revoked=1 WHERE run_id=?', (uid,))
                raise RuntimeError('rollback')
        self.assertEqual(s.events_after('main', cursor), (cursor, ()))
        s.cancel_run('main', uid)
        with self.assertRaises(ValueError):
            s.cancel_run('main', uid)
        high, events = s.events_after('main', cursor)
        self.assertEqual([(e.kind, e.run_id, e.state) for e in events],
                         [('run', uid, 'CANCELLED')])
        self.assertEqual(s.snapshot('main').cursor, high)
        self.assertEqual(s.run('main', uid).status, 'CANCELLED')
        self.assertFalse(s.events_after('elsewhere', cursor)[1])
        self.assertEqual(self.db.execute('SELECT revoked FROM run_checkpoints').fetchone(), (1,))
        self.assertEqual(self.db.execute('SELECT status FROM runs').fetchone(), ('PAUSED',))
        with self.assertRaises(ValueError):
            s.resume_run('main', uid)
        self.assertFalse(self.manager.active)

    async def test_retry_failed_preparation_creates_one_new_run(self):
        from unittest.mock import patch
        s = self.service
        with patch.object(self.manager.agent, 'build_context', side_effect=ValueError('fault')):
            s.submit('main', 'try again')
            first = self.manager.active[self.key]
            await first.worker
        self.assertEqual(self.db.execute('SELECT status FROM runs').fetchone(), ('FAILED',))
        with self.assertRaises(ValueError):
            s.resume_run('main', first.id)
        self.release.set()
        self.assertEqual(s.run_controls('main', first.id)['actions'], ['retry', 'cancel'])
        info = self.manager.control(self.key, '/retry-run', first.id)
        second = self.manager.active[self.key]
        self.assertIn(second.id, info)
        await second.worker
        self.assertEqual(self.db.execute('SELECT status,retry_of,resumed_from FROM runs ORDER BY rowid').fetchall(),
                         [('FAILED', None, None), ('COMPLETED', first.id, None)])
        self.assertEqual([m['content'] for m in s.history('main')], ['try again', 'done'])
        with self.assertRaises(ValueError):
            s.retry_run('main', first.id)

    async def test_interrupted_execution_restores_guard_and_historical_boundary(self):
        s = self.service
        s.submit('main', 'work')
        run = self.manager.active[self.key]
        await asyncio.wait_for(self.started.wait(), 2)
        with self.db:
            self.db.execute("UPDATE runs SET last_turn=42,guard='{}' WHERE id=?", (run.id,))
        run.interrupt('SYSTEM_SHUTDOWN')
        await run.worker
        with self.db:
            self.db.execute('UPDATE runs SET last_turn=NULL,guard=NULL WHERE id=?', (run.id,))
        new = s.resume_run('main', run.id)
        self.assertEqual(self.db.execute('SELECT guard,last_turn FROM runs WHERE id=?', (new,)).fetchone(),
                         ('{}', 42))
        s.cancel_run('main', new)
        await self.manager.active[self.key].worker

    async def test_input_binding_queue_and_foreground_selection(self):
        s = self.service
        original = s.submit_input('main', 'one', 'first')
        job = s.start_background('main', 'second')
        queued = s.submit_input('main', 'third', 'third', 'queue')
        snap = s.snapshot('main')
        self.assertEqual(snap.foreground.run_id, original['run_id'])
        self.assertEqual(snap.runs[0].run_id, job)
        self.assertEqual(snap.pending_inputs, (queued['input_id'],))
        self.assertIsNone(queued['run_id'])
        self.assertTrue(s.withdraw_input('main', queued['input_id']))
        with self.assertRaises(ValueError):
            s.withdraw_input('main', original['input_id'])
        self.assertFalse(s.snapshot('main').pending_inputs)
        s.create_session('other')
        with self.assertRaises(ValueError):
            s.run('other', job)
        self.release.set()
        await asyncio.gather(self.manager.active[self.key].worker, self.manager.jobs[job].worker)
        self.assertEqual(s.snapshot('main').foreground.run_id, original['run_id'])

    async def test_v1_stale_control_cannot_cancel_new_attempt(self):
        from app_protocol import Protocol
        def connect():
            client = Protocol(self.service, None, online=True)
            client.call('initialize', {'protocol_version': 1})
            return client

        old = connect()
        params = dict(session='main', text='one', request_id='one')
        receipt = old.call('task.submit', params)
        original = self.manager.active[self.key]
        control = dict(session='main', run_id=original.id)
        peer = connect()
        peer.call('run.pause', control)
        await original.worker
        resumed = peer.call('run.resume', control)
        self.assertEqual(resumed.resumed_from, original.id)
        self.assertEqual(peer.call('input.submit', params)['run_id'], original.id)
        target = dict(session='main', task_id=receipt.task_id)
        for stale in (old, connect()):
            stale.call('task.submit', params)
            reply = stale.request(dict(jsonrpc='2.0', id=1, method='task.cancel', params=target))
            self.assertEqual(reply['error']['code'], -32004)
        self.assertEqual(self.service.run('main', resumed.run_id).status, 'RUNNING')
        old.call('runtime.snapshot', dict(session='main'))
        old.call('task.cancel', target)
        await self.manager.active[self.key].worker
        self.assertEqual(self.service.run('main', resumed.run_id).status, 'CANCELLED')

    async def test_run_only_event_scope_and_redaction(self):
        s = self.service
        cursor = s.snapshot('main').cursor
        with self.db:
            run_store.start(self.db, self.manager.owner(self.key), 'solo', started=1,
                            mode='foreground', limits={}, pid=None)
            self.db.execute("UPDATE runs SET phase='PRIVATE',reason='SECRET' WHERE id='solo'")
        self.assertFalse(s.snapshot('main', legacy=True).tasks)
        self.assertEqual(s.snapshot('main').foreground.run_id, 'solo')
        self.assertNotIn('SECRET', repr(s.run('main', 'solo')))
        events = s.events_after('main', cursor)[1]
        self.assertEqual([(e.run_id, e.state) for e in events], [('solo', 'RUNNING'), ('solo', 'UNKNOWN')])
        s.create_session('other')
        self.assertFalse(s.events_after('other', cursor)[1])

    async def test_core_execution_without_legacy_views(self):
        self.assertIsInstance(self.manager, RunManager)
        with self.db:
            for view in ('tasks', 'task_runs', 'task_inputs', 'task_ops', 'task_questions'):
                self.db.execute(f'DROP VIEW {view}')
        service = self.service
        uid = service.submit_input('main', 'work', 'first')['run_id']
        await self.started.wait()
        first = self.manager.active[self.key]
        service.pause_run('main', uid)
        await first.worker
        resumed = service.resume_run('main', uid)
        job = service.start_background('main', 'background')
        self.release.set()
        await asyncio.gather(self.manager.active[self.key].worker, self.manager.jobs[job].worker)
        self.assertEqual(service.background_result('main', job), ('COMPLETED', 'done'))
        self.assertEqual(service.snapshot('main').foreground.run_id, resumed)
        self.assertEqual(service.run('main', resumed).resumed_from, uid)
        self.assertEqual(self.db.execute('SELECT answer FROM runs WHERE id=?', (resumed,)).fetchone(), ('done',))
        self.assertIn('COMPLETED', self.manager.control(self.key, '/status', resumed))
        self.manager.reset(self.key)
        self.assertFalse(service.snapshot('main').runs)

    async def test_peer_cannot_withdraw_by_input_or_batch(self):
        s = self.service
        s.submit_input('main', 'working', 'a')
        await self.started.wait()
        uid = s.submit_input('main', 'later', 'b', 'queue')['input_id']
        batch = self.manager.session_runtime(self.key).pending()[0][0]
        _, peer = self.open()
        for withdraw, target in ((peer.withdraw_input, uid), (peer.withdraw_batch, batch)):
            with self.assertRaisesRegex(ValueError, '其他终端'):
                withdraw('main', target)
        self.assertEqual(s.snapshot('main').pending_inputs, (uid,))
        self.assertTrue(s.withdraw_input('main', uid))
        with self.assertRaises(ValueError):
            s.withdraw_input('main', uid)
        self.release.set()
        await self.manager.active[self.key].worker
        self.assertEqual(self.db.execute('SELECT count(*) FROM runs').fetchone(), (1,))

    async def test_single_withdraw_preserves_group_until_explicit_batch_cancel(self):
        runtime = self.manager.session_runtime(self.key)
        with transaction(self.db, immediate=True):
            batch = runtime.enqueue([('x', 1, 'first'), ('y', 2, 'second')], held=True)
        s = self.service
        with self.assertRaisesRegex(ValueError, '整批'):
            s.withdraw_input('main', 'x')
        self.assertEqual(s.snapshot('main').pending_inputs, ('x', 'y'))
        self.assertTrue(s.withdraw_input('main', 'y', whole_batch=True))
        self.assertFalse(s.snapshot('main').pending_inputs)
        with transaction(self.db, immediate=True), self.assertRaises(ValueError):
            runtime.claim(batch)

    async def test_claim_prevents_late_withdraw(self):
        runtime = self.manager.session_runtime(self.key)
        with transaction(self.db, immediate=True):
            runtime.enqueue([('x', 1, 'first')])
        runtime.advance()
        run = runtime.active
        with self.assertRaises(ValueError):
            self.service.withdraw_input('main', 'x', whole_batch=True)
        self.assertEqual(run.inputs(), 'first')
        self.release.set()
        await run.worker

    async def test_targeted_input_is_never_reassigned_or_queued(self):
        from app_protocol import Protocol
        s = self.service
        client = Protocol(s, None, online=True)
        client.call('initialize', {'protocol_version': 1})
        def send(**params):
            return client.request(dict(jsonrpc='2.0', id=1, method='input.submit',
                                       params=dict(session='main', text='only A', **params)))
        a = s.submit_input('main', 'first', 'a')['run_id']
        run = self.manager.active[self.key]
        params = dict(request_id='extra', mode='steer', expected_run_id=a)
        receipt = send(**params)['result']
        self.assertEqual(receipt['run_id'], a)
        self.assertEqual(send(**params)['result'], receipt)
        self.assertEqual(run.waiting, ['only A'])
        s.pause_run('main', a)
        self.assertIn('error', send(request_id='late', expected_run_id=a))
        await run.worker
        self.assertIn('error', send(request_id='late', expected_run_id=a))
        b = s.submit_input('main', 'other', 'b')['run_id']
        for mode in ('interrupt', 'steer', 'queue'):
            self.assertIn('error', send(mode=mode, request_id='late', expected_run_id=a))
        self.assertIn('error', send(request_id='missing', mode='steer'))
        self.assertIn('error', send(request_id='queue', mode='queue', expected_run_id=b))
        self.assertEqual(send(**dict(params, expected_run_id=b))['error']['code'], -32003)
        _, peer = self.open()
        self.assertEqual(peer.submit_input('main', 'only A', **params), receipt)
        self.assertFalse(self.manager.active[self.key].waiting)
        self.assertFalse(s.snapshot('main').pending_inputs)
        self.assertEqual(self.db.execute('SELECT count(*) FROM inputs').fetchone(), (3,))
        self.assertEqual(send(request_id='late', expected_run_id=b)['result']['run_id'], b)
        self.release.set()
        await self.manager.active[self.key].worker

    async def test_redirects_include_unsettled_requests_in_next_output_cap(self):
        from budget import Limits
        self.manager.agent.loop.limits = Limits(tokens=12000)
        s = self.service
        s.submit_input('main', 'start', 'a')
        run = self.manager.active[self.key]
        for i in range(3):
            await asyncio.wait_for(self.started.wait(), 2)
            self.started.clear()
            s.submit_input('main', 'redirect', str(i), expected_run_id=run.id)
        self.release.set()
        await asyncio.wait_for(run.worker, 2)
        amounts = self.db.execute('SELECT state,tokens FROM budget_holds ORDER BY rowid').fetchall()
        self.assertEqual([state for state, _ in amounts], ['HELD'] * 3)
        self.assertEqual(sum(tokens for _, tokens in amounts), 12000)
        self.assertEqual(run.budget.usage.total, 12000)
        self.assertTrue(run.budget.usage.incomplete)
        self.assertEqual(s.run('main', run.id).tokens, 12000)

    async def test_resume_deducts_previous_hold_only_once(self):
        from budget import Limits
        self.manager.agent.loop.limits = Limits(tokens=15000)
        uid = await self.paused_run()
        held = self.service.run('main', uid).tokens
        self.assertGreater(held, 0)
        self.started.clear()
        self.service.resume_run('main', uid)
        run = self.manager.active[self.key]
        await asyncio.wait_for(self.started.wait(), 2)
        self.assertEqual(run.limits.tokens, 15000 - held)
        self.release.set()
        await run.worker
        self.assertEqual(run.budget.usage.total, self.service.run('main', run.id).tokens)
        self.assertLess(run.budget.usage.total, held)

    async def test_v2_pages_all_lists_without_reading_legacy_tasks(self):
        from app_protocol import Protocol, encode
        from dataclasses import asdict
        from unittest.mock import patch
        client = Protocol(self.service, None, online=True)
        hello = client.call('initialize', {'protocol_version': 2})
        self.assertNotIn('task.get', hello['methods'])
        with transaction(self.db, immediate=True):
            runtime = self.manager.session_runtime(self.key)
            for i in range(101):
                self.db.execute("""INSERT INTO runs(id,timeline_id,scope,session,mode,status,started)
                    VALUES(?,?,?,?,'foreground','COMPLETED',1)""", (f'r{i}', f't{i}', *runtime.owner))
                runtime.enqueue([(f'i{i}', i, 'queued')], held=True)
                self.db.execute("INSERT INTO deliveries(id,task,scope,session,body) VALUES(?,?,?,?,?)",
                                (f'r{i}', f't{i}', *runtime.owner, 'private'))
        with patch.object(self.service, '_states', side_effect=AssertionError('legacy scan')):
            page = asdict(client.call('runtime.snapshot', {'session': 'main'}))
            tail = asdict(client.call('runtime.snapshot', {'session': 'main', 'offset': page['next_offset']}))
        self.assertNotIn('tasks', page)
        self.assertEqual(page['pending_deliveries'][0], 'r100')
        self.assertNotIn(b'private', encode(page))
        self.assertIsNone(tail['next_offset'])
        self.assertEqual(page['foreground']['run_id'], tail['foreground']['run_id'])
        self.assertEqual(page['cursor'], tail['cursor'])
        for name in ('pending_inputs', 'pending_deliveries', 'runs'):
            self.assertEqual((len(page[name]), len(tail[name])), (100, 1))
            self.assertTrue(set(map(repr, page[name])).isdisjoint(map(repr, tail[name])))
        for method, params, code in [('task.get', dict(session='main', task_id='t1'), -32601),
                                     ('initialize', dict(protocol_version=1), -32001),
                                     ('runtime.snapshot', dict(session='main', offset=-1), -32602)]:
            reply = client.request(dict(jsonrpc='2.0', id=1, method=method, params=params))
            self.assertEqual(reply['error']['code'], code)

    async def test_v1_disconnect_between_run_and_task_replays_only_mirror(self):
        from app_protocol import Protocol
        from unittest.mock import patch
        received = asyncio.Queue()
        client = Protocol(self.service, received.put, online=True)
        self.addAsyncCleanup(client.close)
        client.call('initialize', {'protocol_version': 1})
        s = self.service
        uid = await self.paused_run()
        with patch('app_protocol.MAX_RESULT', 10):
            reply = client.request(dict(jsonrpc='2.0', id=1, method='runtime.snapshot', params={'session': 'main'}))
            self.assertEqual(reply['error']['code'], -32007)
            self.assertFalse(client.legacy.observed)
        before = client.call('runtime.snapshot', {'session': 'main'}).cursor
        s.cancel_run('main', uid)
        self.assertEqual(self.db.execute("SELECT count(*) FROM run_events WHERE kind='task'").fetchone(), (0,))
        after = client.call('runtime.snapshot', {'session': 'main'}).cursor
        self.assertEqual(after, before + 2)
        for cursor, expected in ((before, 'run'), (before + 1, 'task')):
            sub = client.call('events.subscribe', dict(session='main', cursor=cursor))
            event = (await asyncio.wait_for(received.get(), 2))['params']['event']
            self.assertEqual((event['kind'], event['state'], event['seq']), (expected, 'CANCELLED', cursor + 1))
            self.assertEqual(event['run_id'], uid)
            client.call('events.unsubscribe', sub)
            while not received.empty():
                received.get_nowait()

    async def test_v1_boundary_preserves_old_event_ids_across_upgrade_and_pruning(self):
        from app_protocol import Protocol
        s = self.service
        uid = await self.paused_run()
        with self.db:
            self.db.execute("""INSERT INTO run_events(root,kind,state,run_id)
                SELECT timeline_id,'task','PAUSED',id FROM runs WHERE id=?""", (uid,))
            self.db.execute('UPDATE v1_event_boundary SET seq=(SELECT max(seq) FROM run_events)')
        last = s.event_cursor()
        client = Protocol(s, None, online=True)
        client.call('initialize', {'protocol_version': 1})
        self.assertEqual(client.call('runtime.snapshot', {'session': 'main'}).cursor, last)
        self.assertEqual(s.events_after('main', last-1), (last, ()))
        old = s.events_after('main', last-1, legacy=True)[1][0]
        self.assertEqual([e['seq'] for e in client.legacy.project(old, last-1)], [last])
        with self.db:
            self.db.execute('DELETE FROM run_events')
        s.cancel_run('main', uid)
        self.assertEqual(client.call('runtime.snapshot', {'session': 'main'}).cursor, last+2)
        self.assertEqual(s.snapshot('main').cursor, last+1)

    async def test_cancelled_review_waiter_leaves_worker_and_approval_intact(self):
        (self.root / 'a.md').write_text('sample')
        uid = self.service.submit_input('main', 'read', 'approval')['run_id']
        run = self.manager.active[self.key]
        await asyncio.wait_for(self.started.wait(), 2)
        watcher = asyncio.create_task(run.wait_for_review())
        await asyncio.sleep(0)
        watcher.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await watcher
        self.assertFalse(run.worker.done())
        self.release.set()
        await asyncio.wait_for(run.wait_for_review(), 2)
        self.service.decide('main', uid, run.review.code, True)
        await asyncio.wait_for(run.worker, 2)
        self.assertFalse(run.review_ready.is_set())
        self.assertEqual(self.service.run('main', uid).status, 'COMPLETED')

    async def test_protocol_session_switch_uses_session_parameter_in_both_versions(self):
        from app_protocol import Protocol
        self.service.create_session('other')
        for version in (1, 2):
            client = Protocol(self.service, None, online=True)
            client.call('initialize', dict(protocol_version=version))
            for name in ('main', 'other'):
                reply = client.request(dict(jsonrpc='2.0', id=1, method='session.switch', params=dict(session=name)))
                self.assertEqual(reply['result'], name)
                self.assertEqual(self.service.current_session(), name)

    async def test_chain_page_advisory_controls_and_peer(self):
        s = self.service
        uid = await self.paused_run()
        self.assertEqual(s.run_controls('main', uid)['actions'], ['resume', 'cancel'])
        offline = LocalService(self.manager, online=False)
        self.assertEqual(offline.run_controls('main', uid)['blocked_reason'], 'OFFLINE')
        newer = s.resume_run('main', uid)
        self.assertEqual(s.run_controls('main', uid)['blocked_reason'], 'SUPERSEDED')
        first = s.run_chain('main', newer, limit=1)
        self.assertEqual(first['runs'][0].run_id, uid)
        self.assertEqual(first['head_run_id'], newer)
        last = s.run_chain('main', uid, offset=first['next_offset'])
        self.assertEqual(last['runs'][0].resumed_from, uid)
        self.assertIsNone(last['next_offset'])
        s.submit_input('main', 'queued', 'second', 'queue')
        _, peer = self.open()
        self.assertEqual(peer.run_controls('main', newer)['blocked_reason'], 'OTHER_OWNER')
        self.assertIsNone(peer.input_queue('main')['items'][0]['withdrawal'])
        s.create_session('separate')
        for method in (s.run_controls, s.run_chain, s.question):
            with self.assertRaises(ValueError):
                method('separate', newer)
        self.assertFalse(s.input_queue('separate')['items'])
        self.assertIsNone(s.input_receipt('separate', 'second'))
        self.assertEqual(s.input_receipt('main', 'second')['state'], 'PENDING')
        self.assertFalse(s.event_page('separate')['events'])

    async def test_queue_page_batch_and_filtered_replay(self):
        s = self.service
        runtime = self.manager.session_runtime(self.key)
        with transaction(self.db, immediate=True):
            batch = runtime.enqueue([('one', 1, 'A' * 1200), ('two', 2, 'B')], held=True)
        page = s.input_queue('main', limit=1)
        item, = page['items']
        self.assertEqual((item['batch_id'], item['batch_size'], item['withdrawal']), (batch, 2, 'batch'))
        self.assertTrue(item['truncated'] and item['held'])
        self.assertEqual(len(item['preview']), 1024)
        self.assertEqual(s.input_queue('main', offset=page['next_offset'])['items'][0]['input_id'], 'two')
        with self.db:
            self.db.executemany("INSERT INTO run_events(root,kind,state) VALUES(?,'hidden','PRIVATE')",
                                [(batch,)] * 256)
            self.db.execute("INSERT INTO run_events(root,kind,state) VALUES(?,'input','PENDING')", (batch,))
        hidden = s.event_page('main', cursor=page['cursor'])
        self.assertTrue(hidden['has_more'])
        self.assertFalse(hidden['events'])
        tail = s.event_page('main', cursor=hidden['cursor'])
        self.assertFalse(tail['has_more'])
        self.assertEqual(tail['events'][0].timeline_id, batch)
        with self.db:
            self.db.execute('DELETE FROM run_events WHERE seq<=?', (hidden['cursor'],))
        with self.assertRaises(SnapshotRequired):
            s.event_page('main', cursor=page['cursor'])
        self.assertEqual(s.event_page('main')['events'], tail['events'])

    async def test_resume_only_selected_held_head(self):
        from app_protocol import Protocol
        s = self.service
        client = Protocol(s, None, online=True)
        client.call('initialize', {'protocol_version': 2})
        runtime = self.manager.session_runtime(self.key)
        with transaction(self.db, immediate=True):
            first = runtime.enqueue([('a', 1, 'one')], held=True)
            second = runtime.enqueue([('b', 2, 'two')], held=True)
        self.assertEqual(s.input_queue('main')['resumable_batch_id'], first)
        with self.assertRaises(ValueError):
            s.resume_input('main', second)
        with self.assertRaises(ValueError):
            LocalService(self.manager, online=False).resume_input('main', first)
        params = dict(session='main', batch_id=first, request_id='start')
        started = client.dispatch('input.resume', params.copy())
        self.assertEqual(started, client.dispatch('input.resume', params.copy()))
        self.assertEqual(started.timeline_id, first)
        self.release.set()
        await runtime.active.worker
        self.assertEqual(s.input_queue('main')['resumable_batch_id'], second)
        with self.assertRaises(ValueError):
            s.resume_input('main', first)
        self.assertFalse(runtime.active)
