import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import threading
import unittest

from agent import CLI, SessionManager
from application import RuntimeConfig, build_agent
from reminders import ReminderCommands, Reminders
from tasks import TaskManager
from test_delegation import calls, answer
from workspace import Workspace


def utc(value):
    return int(datetime.fromisoformat(value + '+00:00').timestamp())


class ReminderTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.ws = Workspace(Path(temp.name))
        self.path = self.ws.root / 'db'
        self.sessions = SessionManager(self.path, self.ws)
        self.db = self.sessions.db
        self.addCleanup(self.db.close)
        self.now = utc('2030-01-01T08:00')
        self.store = Reminders(self.db, self.sessions.root, lambda: self.now)

    async def create(self, freq='once', start='2030-01-01T09:00', zone='UTC'):
        change = self.store.prepare('create', '', freq, start, zone, '投递')
        await change.commit()
        return self.db.execute('SELECT id FROM schedules ORDER BY rowid DESC').fetchone()[0]

    async def test_stopped_scheduler_keeps_due_slot(self):
        uid = await self.create()
        self.now += 3600
        with self.db:
            self.db.execute('UPDATE governance SET stopped=1')
        self.assertEqual(self.store.tick(), [])
        with self.db:
            self.db.execute('UPDATE governance SET stopped=0')
        self.assertEqual(self.store.tick(), [uid])

    async def test_concurrent_workers_and_restart(self):
        uid = await self.create()
        self.now += 3600
        barrier = threading.Barrier(2, timeout=3)

        def worker():
            db = sqlite3.connect(self.path)
            try:
                store = Reminders(db, self.sessions.root, lambda: self.now)
                barrier.wait()
                return store.tick()
            finally:
                db.close()

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = await asyncio.gather(
                *(asyncio.get_running_loop().run_in_executor(pool, worker) for _ in range(2))
            )
        self.assertEqual(sorted(results), [[], [uid]])
        self.assertEqual(self.store.tick(), [])
        self.assertEqual(self.store.inbox().count('投递'), 1)
        self.assertEqual(self.store.get(uid).state, 'DONE')

    async def test_atomic_rollback(self):
        uid = await self.create()
        self.now += 3600
        self.db.execute(
            "CREATE TRIGGER fail BEFORE UPDATE ON schedules BEGIN SELECT RAISE(ABORT,'stop'); END"
        )
        with self.assertRaises(sqlite3.IntegrityError):
            self.store.tick()
        self.assertEqual(self.store.get(uid).state, 'ACTIVE')
        self.assertEqual(self.db.execute('SELECT count(*) FROM reminder_inbox').fetchone()[0], 0)
        self.db.execute('DROP TRIGGER fail')
        self.assertEqual(self.store.tick(), [uid])

    async def test_offline_interval_stays_anchored(self):
        uid = await self.create('every:60')
        self.now = utc('2030-01-01T12:55')
        self.assertEqual(self.store.tick(), [uid])
        self.assertIn('跳过 3 次', self.store.inbox())
        self.assertIn('12:00', self.store.inbox())
        self.assertEqual(self.store.get(uid).due, utc('2030-01-01T13:00'))
        self.assertEqual(self.store.tick(), [])
        self.now += 300
        self.assertEqual(self.store.tick(), [uid])
        self.assertEqual(self.store.inbox().count('投递'), 2)

    async def test_late_once(self):
        await self.create()
        self.now += 86400 + 3601
        self.assertEqual(self.store.tick(), [])
        self.assertIn('逾期归档', self.store.inbox())

    async def test_dst_gap_and_fold(self):
        spring = await self.create('daily', '2030-03-09T02:30', 'America/New_York')
        self.now = utc('2030-03-09T07:30')
        self.assertEqual(self.store.tick(), [spring])
        self.assertEqual(self.store.get(spring).due, utc('2030-03-10T07:00'))
        self.now = utc('2030-03-10T07:00')
        self.store.tick()
        self.assertEqual(self.store.get(spring).due, utc('2030-03-11T06:30'))
        await self.store.prepare('cancel', spring).commit()
        fall = await self.create('weekly', '2030-11-03T01:30', 'America/New_York')
        self.now = utc('2030-11-03T05:30')
        self.assertEqual(self.store.tick(), [fall])
        self.now += 3600
        self.assertEqual(self.store.tick(), [])
        self.assertEqual(self.store.get(fall).due, utc('2030-11-10T06:30'))

    async def test_pause_move_resume_and_stale_approval(self):
        uid = await self.create('daily')
        old = self.store.prepare('cancel', uid)
        await self.store.prepare('pause', uid).commit()
        self.assertIn('工具失败', await old.commit())
        self.now += 3601
        self.assertEqual(self.store.tick(), [])
        await self.store.prepare('move', uid, 'weekly', '2030-01-01T11:00', 'UTC').commit()
        self.assertIsNone(self.store.get(uid).due)
        await self.store.prepare('resume', uid).commit()
        self.assertEqual(self.store.get(uid).due, utc('2030-01-01T11:00'))
        await self.store.prepare('cancel', uid).commit()
        self.now += 86400
        self.assertEqual(self.store.tick(), [])

    async def test_workspace_isolation(self):
        uid = await self.create()
        other = Reminders(self.db, 'other', lambda: self.now)
        self.now += 3600
        with self.assertRaises(ValueError):
            other.prepare('cancel', uid)
        self.assertEqual(other.tick(), [])
        self.assertEqual(self.store.tick(), [uid])
        self.assertNotIn('投递', other.inbox())

    async def test_local_confirmation(self):
        cli = ReminderCommands(self.sessions)
        cli.store = self.store
        preview = await cli.execute('/remind', 'daily 2030-01-02T09:00 Asia/Shanghai 测试')
        self.assertNotIn('测试', self.store.status())
        code = preview.split('confirm ')[1].split()[0]
        await cli.execute('/remind', 'confirm ' + code)
        self.assertIn('测试', self.store.status())
        with self.assertRaises(ValueError):
            await cli.execute('/remind', 'confirm ' + code)

    async def test_invalid_rules(self):
        for args in [
            ('every:0', '2030-02-01T12:00', 'UTC'),
            ('once', '2030-02-31T12:00', 'UTC'),
            ('daily', '2030-01-01T01:00', 'UTC'),
            ('weekly', '2030-02-01T12:00', 'Invalid/Here'),
        ]:
            with self.assertRaises(ValueError):
                await self.create(*args)

    async def test_model_requires_approval(self):
        requests = []

        async def model(messages, **kwargs):
            requests.append(kwargs['tools'])
            if len(requests) == 1:
                return calls(
                    (
                        'manage_reminder',
                        dict(
                            action='create',
                            text='投递',
                            frequency='weekly',
                            start='2090-01-02T09:00',
                            zone='Asia/Shanghai',
                        ),
                    )
                )
            return answer('done')

        config = RuntimeConfig(reminders=True, skills=False, memory=False)
        agent = build_agent(self.sessions, self.ws, config, [], lambda _: None, model_factory=lambda _: model)
        manager = TaskManager(agent, lambda *_: None)
        self.addAsyncCleanup(manager.close)
        key = manager.key(CLI)
        manager.submit(key, '提醒我投递')
        run = manager.active[key]

        async def approve():
            while not run.review and not run.worker.done():
                await asyncio.sleep(0.001)
            self.assertIsNotNone(run.review)
            self.assertIn('Asia/Shanghai', run.review.preview)
            self.assertNotIn('投递', self.store.status())
            manager.control(key, '/approve', run.review.code)
            await run.worker

        await asyncio.wait_for(approve(), 3)
        self.assertIn('投递', self.store.status())
        self.assertEqual(len(requests), 2)

    async def test_restart_real_scheduler(self):
        import shutil
        import sys
        from datetime import timezone
        from time import time

        # Run the CLI against a disposable copy so it cannot migrate a personal database.
        for source in Path(__file__).parent.glob('*.py'):
            if not source.name.startswith('test_'):
                shutil.copy(source, self.ws.root)
        shutil.copy(Path(__file__).with_name('penguin'), self.ws.root)
        sessions = SessionManager(self.ws.root / '.sessions.sqlite3', self.ws)
        self.addCleanup(sessions.db.close)
        now = int(time())
        store = Reminders(sessions.db, sessions.root, lambda: now - 600)
        start = datetime.fromtimestamp(now - 120, timezone.utc).strftime('%Y-%m-%dT%H:%M')
        await store.prepare('create', '', 'once', start, 'UTC', 'private-message').commit()
        for i in range(2):
            child = await asyncio.create_subprocess_exec(
                sys.executable,
                '-B',
                '-S',
                'penguin',
                '--scheduler',
                cwd=self.ws.root,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.STDOUT,
            )
            try:

                async def wait_for_trigger(child=child, i=i):
                    while line := await child.stdout.readline():
                        self.assertNotIn(b'private-message', line)
                        if ('已入箱。' if not i else '调度器运行中') in line.decode():
                            return
                    self.fail('调度器提前退出')

                await asyncio.wait_for(wait_for_trigger(), 5)
                if i:
                    previous = sessions.db.execute('SELECT beat FROM scheduler_heartbeat').fetchone()
                    self.assertIsNotNone(previous)
            finally:
                if child.returncode is None:
                    child.terminate()
                await child.communicate()
        self.assertEqual(store.inbox().count('private-message'), 1)
