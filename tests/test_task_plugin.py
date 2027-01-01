"""Real terminal dispatch and SQLite, isolated workspace, scripted model."""
import asyncio
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest

from agent import CLI, SessionManager
from application import RuntimeConfig, build_agent
from commands import LocalCommands
from extensions import Catalog
from run_manager import RunManager
from workspace import Workspace


MANIFEST = Path(__file__).resolve().parents[1] / 'examples' / 'plugins' / 'task_plugin.json'


class TaskPluginTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.started, self.release = asyncio.Event(), asyncio.Event()
        self.prompts = []
        self.log = []

    async def model(self, messages, **kwargs):
        self.prompts.append(messages)
        self.started.set()
        await self.release.wait()
        return dict(finish_reason='stop', message=dict(content='private answer'))

    def open(self, *, disabled=False, online=True, folder='.'):
        ws = Workspace(self.root / folder)
        sessions = SessionManager(self.root / 'test.db', ws)
        self.addCleanup(sessions.db.close)
        catalog = Catalog([MANIFEST], ['local.tasks'], ['local.tasks'] if disabled else [])
        bundle = self.enterContext(catalog.start())
        agent = build_agent(sessions, ws, RuntimeConfig(extensions=bundle, memory=False, skills=False),
                            [], lambda _: None, config_dir=self.root, model_factory=lambda _: self.model)
        self.manager = RunManager(agent, lambda *_: True)
        self.addAsyncCleanup(self.manager.close)
        self.commands = LocalCommands(self.manager, ws, [], online, self.log.append)
        self.addAsyncCleanup(self.commands.close)
        self.db = sessions.db
        self.key = self.manager.key(CLI)
        return bundle

    async def task(self, text):
        await self.commands.execute('/task ' + text)
        return self.log[-1]

    async def new(self, title):
        return (await self.task('new ' + title)).split()[-1]

    async def test_disabled_and_revoked_commands_leave_no_state(self):
        self.open(disabled=True)
        self.assertEqual(await self.task('list'), '未知命令')
        self.release.set()
        self.commands.service.submit_input('main', 'ordinary', 'once')
        await self.manager.active[self.key].worker
        self.assertFalse(self.db.execute("SELECT 1 FROM sqlite_master WHERE name LIKE 'local_task%'").fetchone())
        bundle = self.open()
        self.assertNotIn('task', self.manager.agent.loop.execute.entries)
        self.assertEqual(await self.task('list'), '暂无任务')
        bundle.close()
        self.assertEqual(await self.task('list'), '未知命令')

    async def test_offline_dependencies_cycles_and_archive(self):
        self.open(online=False)
        parent = await self.new('prepare report')
        child = (await self.task(f'split {parent} gather notes')).split()[-1]
        needed = await self.new('read source')
        await self.task(f'depend {child} {needed}')
        with self.assertRaisesRegex(ValueError, '循环'):
            await self.task(f'depend {needed} {parent}')
        with self.assertRaisesRegex(ValueError, '前置'):
            await self.task(f'done {parent} premature')
        with self.assertRaisesRegex(ValueError, 'online'):
            await self.task(f'run {needed}')
        await self.task(f'undepend {child} {needed}')
        await self.task(f'done {child} notes.md')
        self.assertIn('1/1', await self.task(f'show {parent}'))
        await self.task(f'done {parent} final.md')
        self.assertNotIn(parent, await self.task('list'))
        self.assertIn('final.md', await self.task('archive'))
        with self.assertRaises(ValueError):
            await self.task(f'split {parent} more')
        self.assertFalse(self.prompts)
        self.assertFalse(self.db.execute('SELECT 1 FROM runs').fetchone())

    async def test_follow_resume_while_plugin_is_off(self):
        self.open()
        goal = await self.new('study loop')
        await self.task(f'note {goal} never-send-this')
        first = (await self.task(f'run {goal} inspect logs')).split()[-1]
        await asyncio.wait_for(self.started.wait(), 2)
        self.assertIn('inspect logs', str(self.prompts))
        self.assertNotIn('never-send-this', str(self.prompts))
        worker = self.manager.active[self.key].worker
        self.commands.service.pause_run('main', first)
        await worker
        with self.assertRaises(ValueError):
            await self.task(f'done {goal} premature')
        self.open(disabled=True)
        resumed = self.commands.service.resume_run('main', first)
        self.release.set()
        await self.manager.active[self.key].worker
        self.open()
        shown = await self.task(f'show {goal}')
        for text in [first, resumed, 'PAUSED', 'COMPLETED', '待验收', 'never-send-this']:
            self.assertIn(text, shown)
        self.assertNotIn('private answer', shown)
        await self.task(f'done {goal} checked')
        self.assertIn('checked', await self.task('archive'))

    async def test_workspace_session_and_run_ownership(self):
        self.open()
        goal = await self.new('report')
        other = await self.new('other')
        self.release.set()
        run = self.commands.service.submit_input('main', 'standalone', 'one')['run_id']
        await self.manager.active[self.key].worker
        self.commands.service.create_session('second')
        with self.assertRaises(ValueError):
            await self.task(f'link {goal} {run}')
        self.commands.service.switch_session('main')
        await self.task(f'link {goal} {run}')
        await self.task(f'link {goal} {run}')
        with self.assertRaises(ValueError):
            await self.task(f'link {other} {run}')
        self.commands.service.create_session('third')
        second = (await self.task(f'bg {goal} summarize')).split()[-1]
        await self.manager.jobs[second].worker
        shown = await self.task(f'show {goal}')
        self.assertEqual(shown.count(run), 1)
        self.assertIn(second, shown)
        self.manager.reset(self.manager.key(CLI))
        self.assertNotIn(second, await self.task(f'show {goal}'))
        (self.root / 'other').mkdir()
        self.open(folder='other')
        self.assertEqual(await self.task('list'), '暂无任务')
        with self.assertRaises(ValueError):
            await self.task(f'link {goal} {run}')
        with self.assertRaises(ValueError):
            await self.task(f'show {goal}')

    async def test_blocked_and_busy_runs_do_not_steer(self):
        self.open()
        goal = await self.new('report')
        other = await self.new('other')
        await self.task(f'depend {goal} {other}')
        with self.assertRaisesRegex(ValueError, '前置'):
            await self.task(f'bg {goal}')
        await self.task(f'run {other}')
        await asyncio.wait_for(self.started.wait(), 2)
        with self.assertRaises(ValueError):
            await self.task(f'bg {other}')
        another = await self.new('separate')
        with self.assertRaisesRegex(ValueError, '前台'):
            await self.task(f'run {another}')
        self.assertEqual(self.db.execute('SELECT count(*) FROM inputs').fetchone(), (1,))
        self.release.set()
        await self.manager.active[self.key].worker
        with self.assertRaisesRegex(ValueError, '前置'):
            await self.task(f'run {goal}')

    async def test_binding_failure_rolls_back_before_launch(self):
        self.open()
        goal = await self.new('work')
        self.db.execute("""CREATE TEMP TRIGGER reject_binding BEFORE INSERT ON local_task_links
                           BEGIN SELECT RAISE(ABORT, 'binding failed'); END""")
        for mode in ('run', 'bg'):
            with self.assertRaises(sqlite3.IntegrityError):
                await self.task(f'{mode} {goal}')
        self.assertFalse(self.prompts)
        self.assertFalse(self.manager.active or self.manager.jobs)
        for table in ('runs', 'inputs', 'input_queue', 'background_runs', 'local_task_links'):
            self.assertFalse(self.db.execute(f'SELECT 1 FROM {table}').fetchone())

    async def test_run_linkage_survives_retry_and_is_not_double_counted(self):
        from unittest.mock import patch
        self.open()
        goal = await self.new('write summary')
        with patch.object(self.manager.agent, 'build_context', side_effect=ValueError('fault')):
            first = (await self.task(f'run {goal}')).split()[-1]
            await self.manager.active[self.key].worker
        self.assertIn('FAILED', await self.task(f'show {goal}'))
        self.release.set()
        second = self.commands.service.retry_run('main', first)
        await self.manager.active[self.key].worker
        await self.task(f'link {goal} {second}')
        shown = await self.task(f'show {goal}')
        self.assertEqual(shown.count('  Run '), 2)
        self.assertIn('待验收', shown)

    async def test_competing_launches_recheck_under_the_claim_lock(self):
        self.open()
        goal = await self.new('one goal')
        peer = self.db
        self.open()
        original = self.manager.start_local_run

        def race(key, prompt, **options):
            with peer:
                peer.execute("UPDATE local_task_goals SET completed=1,result='elsewhere' WHERE id=?", (goal,))
            return original(key, prompt, **options)

        from unittest.mock import patch
        with patch.object(self.manager, 'start_local_run', side_effect=race):
            with self.assertRaisesRegex(ValueError, '归档'):
                await self.task(f'run {goal}')
        self.assertFalse(self.db.execute('SELECT 1 FROM runs').fetchone())
        self.assertFalse(self.prompts)

    async def test_read_only_commands_do_not_compete_with_another_writer(self):
        self.open()
        self.assertEqual(await self.task('list'), '暂无任务')
        self.assertFalse(self.db.execute("SELECT 1 FROM sqlite_master WHERE name='local_task_goals'").fetchone())
        parent = await self.new('report')
        await self.task(f'split {parent} prepare')
        other = sqlite3.connect(self.root / 'test.db')
        self.addCleanup(other.close)
        other.execute('BEGIN IMMEDIATE')
        self.db.execute('PRAGMA busy_timeout=20')
        self.assertIn('等待前置', await self.task('list'))
        self.assertIn('前置 0/1', await self.task('show ' + parent))
        self.assertEqual(await self.task('archive'), '暂无任务')
