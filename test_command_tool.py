import asyncio
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

from agent import CLI, SessionManager
from assistant import Workspace, make_agent
from command_tool import plan, OUTPUT_LIMIT, stop_group
from tasks import TaskManager


class Commands(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.ws = Workspace(self.root)
        self.sessions = SessionManager(':memory:', self.ws)
        self.addCleanup(self.sessions.db.close)
        self.results = []
        self.agent = make_agent(
            self.sessions,
            self.ws,
            self.model,
            trace=lambda _: None,
            config_dir=self.root / 'config',
            allow_effects=['run_command'],
        )
        self.manager = TaskManager(self.agent, lambda *_: None)
        self.addAsyncCleanup(self.manager.close)
        self.key = self.manager.key(CLI)

    async def model(self, messages, **kwargs):
        if messages[-1]['role'] == 'tool':
            self.results.append(messages[-1]['content'])
            return dict(finish_reason='stop', message=dict(content='done'))
        fn = dict(name='run_command', arguments=json.dumps(self.args))
        return dict(finish_reason='tool_calls', message=dict(tool_calls=[dict(id='cmd', function=fn)]))

    async def begin(self, command, **params):
        self.args = dict(command=command, **params)
        self.manager.submit(self.key, 'run')
        run = self.manager.active[self.key]

        async def pending():
            while not run.review and not run.worker.done():
                await asyncio.sleep(0.005)

        await asyncio.wait_for(pending(), 2)
        return run

    async def approved(self, command, **params):
        run = await self.begin(command, **params)
        self.assertIsNotNone(run.review)
        self.manager.control(self.key, '/approve', run.review.code)
        await asyncio.wait_for(run.worker, 5)
        return self.results[-1]

    def test_reject_unsafe_commands(self):
        (self.root / 'link').symlink_to(self.root)
        for command in [
            'rm file',
            'python3 -c "pass"',
            'git push',
            'git status | cat',
            'git log --output=x',
            'git diff > file',
            'pwd; pwd',
            'python3 ../outside.py',
            'python3 -m unittest ../test',
        ]:
            with self.subTest(command=command), self.assertRaises(ValueError):
                plan(self.root, command, '.')
        for cwd in ['link', '..', '/tmp', '.git']:
            with self.assertRaises(ValueError):
                plan(self.root, 'pwd', cwd)
        for command in ('git diff --stat', 'git status --short', 'git log -3', 'python3 -m unittest -q'):
            self.assertEqual(plan(self.root, command, '.')[0], self.root)

    async def test_refusal_and_changed_script(self):
        script = self.root / 'main.py'
        script.write_text("open('changed','w').close()")
        for approve in [False, True]:
            run = await self.begin('python3 main.py')
            self.assertIn(str(script), run.review.preview)
            if approve:
                script.write_text("open('changed','w').close() # changed")
            self.manager.control(self.key, '/approve' if approve else '/deny', run.review.code)
            await asyncio.wait_for(run.worker, 2)
            self.assertFalse((self.root / 'changed').exists())
            self.assertIn('工具失败', self.results[-1])

    async def test_output_environment_and_workdir(self):
        sub = self.root / 'sub'
        sub.mkdir()
        (sub / 'demo.py').write_text("""import sys,os
print(os.getcwd(),sys.argv[1],os.getenv('ASSISTANT_API_KEY'),flush=True)
print('x'*400000, flush=True)
print('end',file=sys.stderr)
sys.exit(3)
""")
        with patch.dict(os.environ, {'ASSISTANT_API_KEY': 'not-for-child'}):
            result = await self.approved('python3 demo.py "two words"', cwd='sub')
        self.assertIn('退出码 3', result)
        self.assertIn(f'{sub} two words None', result)
        self.assertNotIn('not-for-child', result)
        self.assertIn('省略', result)
        self.assertIn('end', result)
        self.assertLess(len(result), OUTPUT_LIMIT + 100)

    def test_group_probe_failure_still_reaps_leader(self):
        proc = Mock(pid=123)
        proc.poll.return_value = None
        with patch('command_tool.os.killpg', side_effect=[None, PermissionError()]):
            with self.assertRaises(PermissionError):
                stop_group(proc)
        proc.kill.assert_called_once()
        proc.wait.assert_called_once()

    async def test_timeout_and_next_command(self):
        (self.root / 'slow.py').write_text('import time; time.sleep(40)')
        result = await self.approved('python3 slow.py', timeout=1)
        self.assertIn('命令超时', result)
        self.assertIn('退出码 0', await self.approved('pwd'))

    async def test_stop_terminates_descendant(self):
        (self.root / 'child.py').write_text("""import signal,time
signal.signal(signal.SIGTERM,signal.SIG_IGN)
open('ready','w').close()
time.sleep(1.2)
open('late','w').close()
""")
        (self.root / 'parent.py').write_text("""import subprocess,sys
subprocess.run([sys.executable,'child.py'])
""")
        run = await self.begin('python3 parent.py')
        self.manager.control(self.key, '/approve', run.review.code)

        async def started():
            while not (self.root / 'ready').exists():
                await asyncio.sleep(0.01)

        await asyncio.wait_for(started(), 3)
        self.manager.control(self.key, '/stop')
        await asyncio.wait_for(run.worker, 3)
        await asyncio.sleep(1.3)
        self.assertFalse((self.root / 'late').exists())
        self.assertIn('UNKNOWN', self.manager.control(self.key, '/audit'))

    async def test_disabled_background_and_invalid(self):
        agent = make_agent(self.sessions, self.ws, self.model, config_dir=self.root / 'config')
        self.assertFalse(agent.loop.execute.allowed('run_command'))
        run = await self.begin('pwd', timeout=301)
        self.assertIsNone(run.review)
        self.assertIn('INVALID', self.manager.control(self.key, '/audit'))
        self.args = dict(command='pwd')
        job = self.manager.background(self.key, 'run').split()[-1]
        await asyncio.wait_for(self.manager.jobs[job].worker, 2)
        self.assertIn('DENIED', self.manager.control(self.key, '/audit', job))
