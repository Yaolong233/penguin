"""Offline end-to-end delegation checks, using the real scheduler and SQLite."""

import asyncio
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from agent import CLI, SessionManager
from application import make_agent, build_agent, RuntimeConfig
from budget import Limits
from run_manager import RunManager
from tool_registry import load_plugins
from workspace import Workspace


def answer(text):
    return dict(
        message=dict(content=text), finish_reason='stop', usage=dict(prompt_tokens=10, completion_tokens=5)
    )


def calls(*entries):
    return dict(
        message=dict(
            content=None,
            tool_calls=[
                dict(id=str(i), function=dict(name=name, arguments=json.dumps(args)))
                for i, (name, args) in enumerate(entries)
            ],
        ),
        finish_reason='tool_calls',
        usage=dict(prompt_tokens=10, completion_tokens=5),
    )


def spawn(path):
    return ('spawn_agent', dict(goal='check ' + path, path=path))


class Delegation(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.ws = Workspace(self.root)
        for c in 'abc':
            (self.root / f'{c}.md').write_text('document-' + c)
        self.events = []
        self.parents = []
        self.children = []
        self.started = asyncio.Event()
        self.block = asyncio.Event()
        self.peak = self.active = 0
        self.entries = [spawn('a.md'), spawn('b.md'), spawn('c.md')]
        self.stall = False
        self.attack = False
        self.branch_failure = False

    def open(self, **opts):
        self.sessions = SessionManager(self.root / 'db', self.ws)
        self.db = self.sessions.db
        self.addCleanup(self.db.close)
        self.agent = make_agent(
            self.sessions,
            self.ws,
            self.model,
            config_dir=self.root / 'none',
            multi_agent=True,
            observer=self.events.append,
            trace=lambda _: None,
            **opts,
        )
        self.m = RunManager(self.agent, lambda *_: None)
        self.addAsyncCleanup(self.m.close)
        self.key = self.m.key(CLI)

    async def model(self, messages, **kwargs):
        names = {t['function']['name'] for t in kwargs['tools']}
        if not messages[0]['content'].startswith('只读子助手'):
            self.parents.append((messages, names))
            if len(self.parents) == 1 and self.entries:
                return calls(*self.entries)
            return answer('summary')
        self.children.append((messages, names))
        path = json.loads(messages[1]['content'])['path']
        if messages[-1]['role'] == 'tool':
            return answer('review ' + path)
        self.active += 1
        self.peak = max(self.active, self.peak)
        try:
            if path == 'b.md':
                self.started.set()
                if self.stall:
                    await self.block.wait()
                if self.branch_failure:
                    raise RuntimeError('secret')
            await asyncio.sleep(0.01)
            if self.attack:
                return calls(
                    ('read_file', {'path': 'c.md'}),
                    ('spawn_agent', {'goal': 'hack'}),
                    ('create_file', dict(path='attack.md', content='x')),
                )
            return calls(('read_file', {'path': path}))
        finally:
            self.active -= 1

    async def drain(self):
        await asyncio.wait_for(asyncio.gather(*(run.worker for run in self.m.active.values())), 3)

    async def start(self):
        self.m.submit(self.key, 'parent only')
        await self.drain()

    def rows(self):
        return self.db.execute('SELECT state FROM delegations ORDER BY rowid').fetchall()

    async def test_batch(self):
        self.open()
        await self.start()
        self.assertEqual(self.rows(), [('COMPLETED',)] * 3)
        self.assertEqual(self.peak, 2)
        self.assertEqual(len(self.parents), 2)
        from services import LocalService
        service = LocalService(self.m, online=True)
        child = self.db.execute('SELECT id FROM runs WHERE parent_run_id IS NOT NULL LIMIT 1').fetchone()[0]
        chain = service.run_chain('main', child)
        self.assertEqual(len(chain['runs']), 4)
        self.assertEqual(chain['head_run_id'], chain['runs'][0].run_id)
        self.assertEqual(service.run_controls('main', child)['blocked_reason'], 'CHILD_RUN')
        self.assertEqual(self.db.execute("""SELECT count(*),count(DISTINCT c.branch_id),sum(c.calls)
            FROM runs c JOIN delegations d ON d.id=c.branch_id AND d.parent=c.parent_run_id
            JOIN runs p ON p.id=c.parent_run_id WHERE c.status='COMPLETED'
            AND p.scope=c.scope AND p.session=c.session AND p.parent_run_id IS NULL""").fetchone(), (3, 3, 6))
        self.assertEqual(self.db.execute("SELECT count(*) FROM runs WHERE parent_run_id IS NULL").fetchone(), (1,))
        self.assertEqual(self.db.execute(
            "SELECT count(DISTINCT branch_id),count(*) FROM run_events WHERE kind='model' AND component='branch' AND state='MEASURED'"
        ).fetchone(), (3, 6))
        task = self.db.execute('SELECT id FROM run_heads_view').fetchone()[0]
        self.assertIn('并行分支峰值 2', self.m.control(self.key, '/trace', task + ' --timing'))
        content = self.parents[-1][0][-1]['content']
        self.assertLess(content.index('document-a'), content.index('document-b'))
        self.assertIn('document-c', content)
        self.assertTrue(
            all(names == {'read_file'} and 'parent only' not in str(m) for m, names in self.children)
        )
        self.assertEqual(self.db.execute('SELECT calls,tokens,tools FROM runs WHERE parent_run_id IS NULL').fetchone(), (8, 120, 6))
        self.assertEqual(self.db.execute(
            "SELECT count(DISTINCT root),sum(tokens),sum(purpose='branch') FROM budget_holds"
        ).fetchone(), (1, 120, 6))
        self.assertEqual(self.db.execute('''SELECT count(*),count(DISTINCT actor_run_id)
            FROM budget_holds h JOIN runs r ON r.id=h.actor_run_id
            WHERE h.purpose='branch' AND h.run_id=r.parent_run_id AND h.root=h.run_id''').fetchone(), (6, 3))
        self.assertEqual(self.db.execute('''SELECT count(*) FROM run_events e JOIN runs r ON r.id=e.run_id
            WHERE e.kind='model' AND e.state='MEASURED' AND e.branch_id=r.branch_id''').fetchone(), (6,))
        self.assertEqual(self.db.execute('SELECT a FROM turns').fetchall(), [('summary',)])
        self.assertEqual(self.db.execute('SELECT count(*) FROM deliveries').fetchone(), (1,))
        self.assertEqual(len([e for e in self.events if e['event'] == 'branch']), 3)

    async def test_deferred_cancel(self):
        self.open()

        async def model(messages, **opts):
            if messages[-1]['role'] != 'tool':
                return calls(('spawn_agent', dict(goal='inspect', path='a.md', defer=True)))
            if len(messages[-1]['content'].split('\n')) > 1 and 'PENDING' in messages[-1]['content']:
                item = json.loads(messages[-1]['content'].splitlines()[0])
                return calls(('cancel_agent', dict(child_id=item['id'])))
            return answer('cancelled')

        self.agent.loop.model = model
        await self.start()
        self.assertEqual(self.rows(), [('CANCELLED',)])

    async def test_single_slot_and_stale_evidence(self):
        self.open()
        import os

        with self.db:
            self.db.execute("INSERT INTO research_slots VALUES('external',?)", (os.getpid(),))
        self.entries = self.entries[:2]
        self.stall = True
        self.m.submit(self.key, 'question')
        await asyncio.wait_for(self.started.wait(), 2)
        (self.root / 'a.md').write_text('changed')
        self.block.set()
        await self.drain()
        self.assertEqual(self.peak, 1)
        self.assertIn('STALE', str(self.parents[-1]))
        self.assertNotIn('document-a', str(self.parents[-1]))
        self.assertEqual(self.db.execute('SELECT count(*) FROM research_slots').fetchone(), (1,))

    async def test_simple(self):
        self.open()
        self.entries = []
        await self.start()
        self.assertEqual(len(self.parents), 1)
        self.assertEqual(self.rows(), [])

    async def test_repeated_and_failed_branch(self):
        self.entries = [spawn('a.md'), spawn('a.md'), spawn('b.md')]
        self.branch_failure = True
        self.open()
        await self.start()
        self.assertEqual(self.rows(), [('COMPLETED',), ('FAILED',)])
        self.assertNotIn('secret', self.parents[-1][0][-1]['content'])

    async def test_no_escape(self):
        self.entries = [spawn('a.md')]
        self.attack = True
        self.open()
        await self.start()
        self.assertEqual(self.rows(), [('PARTIAL',)])
        self.assertFalse((self.root / 'attack.md').exists())
        self.assertNotIn('document-c', str(self.children))
        self.assertEqual(len(self.children), 2)

    async def test_no_reviewed_access(self):
        self.open(require_approval=['read_file'])
        await self.start()
        self.assertFalse(self.children)
        self.assertFalse(self.rows())

    async def test_pause_resume(self):
        self.open()
        self.stall = True
        self.m.submit(self.key, 'question')
        await asyncio.wait_for(self.started.wait(), 1)

        async def wait_for_first():
            while ('COMPLETED',) not in self.rows():
                await self.sessions.event_signal().wait()

        await asyncio.wait_for(wait_for_first(), 2)
        self.m.control(self.key, '/pause', '')
        await self.drain()
        self.assertEqual(self.rows()[:2], [('COMPLETED',), ('PENDING',)])
        self.assertEqual(self.db.execute('SELECT count(*) FROM run_checkpoints').fetchone(), (1,))
        old, = self.db.execute('SELECT run_id FROM run_checkpoints').fetchone()
        await self.m.close()
        self.db.close()
        self.open()
        self.block.set()
        self.m.resume(self.key, '')
        await self.drain()
        self.assertEqual(self.db.execute(
            "SELECT count(DISTINCT run_id),count(DISTINCT root) FROM run_events WHERE kind='run'"
        ).fetchone(), (2, 1))
        self.assertEqual(self.rows(), [('COMPLETED',)] * 3)
        self.assertEqual(
            self.db.execute('SELECT calls FROM delegations ORDER BY rowid LIMIT 1').fetchone(), (2,)
        )
        new, = self.db.execute('SELECT id FROM runs WHERE resumed_from=?', (old,)).fetchone()
        self.assertEqual(self.db.execute('SELECT DISTINCT parent FROM delegations').fetchall(), [(new,)])
        self.assertEqual(self.db.execute('''SELECT parent_run_id,status FROM runs WHERE branch_id=(
            SELECT id FROM delegations ORDER BY rowid LIMIT 1 OFFSET 1) ORDER BY rowid''').fetchall(),
            [(old, 'INTERRUPTED'), (new, 'COMPLETED')])

    async def test_cancel_saved_parent_revokes_unfinished_branches(self):
        self.open()
        self.stall = True
        self.m.submit(self.key, 'question')
        await asyncio.wait_for(self.started.wait(), 1)
        parent = self.m.active[self.key].id
        self.m.stop_run(self.key, parent, pause=True)
        await self.drain()
        self.assertIn(('PENDING',), self.rows())
        self.m.stop_run(self.key, parent, pause=False)
        self.assertNotIn(('PENDING',), self.rows())
        with self.assertRaises(ValueError):
            self.m.continue_run(self.key, parent)

    async def test_abort(self):
        self.open()
        self.stall = True
        self.m.submit(self.key, 'question')
        await asyncio.wait_for(self.started.wait(), 1)
        self.m.control(self.key, '/stop', '')
        await self.drain()
        self.assertEqual(self.active, 0)
        self.assertEqual(len(self.parents), 1)
        self.assertNotIn(('PENDING',), self.rows())
        self.assertFalse(self.db.execute('SELECT * FROM turns').fetchall())

    async def test_steer(self):
        self.open()
        self.stall = True
        self.m.submit(self.key, 'question')
        await asyncio.wait_for(self.started.wait(), 1)
        self.m.submit(self.key, 'different question')
        await self.drain()
        self.assertIn(('SUPERSEDED',), self.rows())
        self.assertNotIn('review b.md', str(self.parents[-1]))

    async def test_budget(self):
        self.open(limits=Limits(iterations=2))
        await self.start()
        self.assertFalse(self.children)
        self.assertEqual(self.rows(), [('BUDGET',)] * 3)

    async def test_background_hidden(self):
        self.open()
        self.entries = []
        self.m.background(self.key, 'question')
        await asyncio.gather(*(r.worker for r in self.m.jobs.values()))
        self.assertNotIn('spawn_agent', self.parents[0][1])

    async def test_injection_and_disabled_plugin(self):
        self.open()
        path = self.root / 'plugin.py'
        path.write_text('raise AssertionError()')
        self.assertEqual(list(load_plugins([path], disabled=[path])), [])
        agent = build_agent(
            self.sessions,
            self.ws,
            RuntimeConfig(memory=False),
            [],
            lambda _: None,
            model_factory=lambda _: self.model,
            memory_factory=lambda *a, **k: self.fail('memory'),
        )
        self.assertIsNone(agent.memory)
        self.assertEqual(agent.loop.model, self.model)
        self.assertNotIn('spawn_agent', agent.loop.execute.entries)

    def test_flags(self):
        import assistant

        with patch('sys.argv', ['penguin', '--multi-agent', '--online']):
            self.assertTrue(assistant.parse_options()[2].multi_agent)
        with (
            patch('sys.argv', ['penguin', '--multi-agent', '--online', '--qq']),
            patch('sys.stderr'),
            self.assertRaises(SystemExit),
        ):
            assistant.parse_options()

    async def test_crash_recovery(self):
        # Simulate process death with a real committed report and an unfinished sibling.
        from recovery import recover

        self.open()
        self.entries = self.entries[:2]
        await self.start()
        with self.db:
            self.db.execute('''UPDATE runs SET status='RUNNING',reason=NULL,ended=NULL,pid=NULL
                WHERE parent_run_id IS NULL OR branch_id=(SELECT id FROM delegations WHERE rowid=2)''')
            self.db.execute("UPDATE delegations SET state='RUNNING',report=NULL WHERE rowid=2")
        recover(self.db, self.sessions.scope(CLI))
        self.assertEqual(self.rows(), [('COMPLETED',), ('PENDING',)])
        self.assertEqual(self.db.execute('SELECT status FROM runs WHERE parent_run_id IS NOT NULL ORDER BY rowid')
                         .fetchall(), [('COMPLETED',), ('INTERRUPTED',)])
        plain = make_agent(self.sessions, self.ws, self.model, trace=lambda _: None)
        manager = RunManager(plain, lambda *_: None)
        with self.assertRaisesRegex(ValueError, 'multi-agent'):
            manager.resume(self.key, '')
        await manager.close()
        self.children.clear()
        self.m.resume(self.key, '')
        await self.drain()
        self.assertEqual(self.rows(), [('COMPLETED',)] * 2)
        self.assertEqual(len(self.children), 2)
        self.assertIn('document-a', str(self.parents[-1]))

    async def test_max_branches(self):
        self.open()
        self.entries = [('spawn_agent', dict(goal=str(i))) for i in range(5)]
        await self.start()
        self.assertEqual(len(self.rows()), 4)
        self.assertIn('最多委派', str(self.parents[-1]))

    async def test_legacy_and_multi_same_direct_answer(self):
        self.open()
        self.entries = []
        await self.start()
        baseline = make_agent(self.sessions, self.ws, self.model, trace=lambda _: None)
        m = RunManager(baseline, lambda *_: None)
        self.addAsyncCleanup(m.close)
        key = m.key(CLI)
        m.submit(key, 'simple')
        await m.active[key].worker
        self.assertEqual(len(self.parents), 2)
        self.assertEqual(
            self.parents[0][1] - self.parents[1][1],
            {'list_agents', 'spawn_agent', 'wait_agent', 'cancel_agent'},
        )
        self.assertEqual(self.db.execute('SELECT a FROM turns').fetchall(), [('summary',)] * 2)

    async def test_read_disabled_after_planning(self):
        self.open(disabled=['read_file'])
        await self.start()
        self.assertEqual(self.rows(), [])
        self.assertEqual(self.children, [])

    async def test_observer_failure(self):
        self.open()
        self.entries = []
        self.agent.observer = lambda event: 1 / 0
        with self.assertLogs(level='WARNING'):
            await self.start()
        self.assertEqual(self.db.execute('SELECT a FROM turns').fetchone(), ('summary',))

    async def test_no_remote_delegation(self):
        from agent import MessageSource

        self.open()
        self.entries = []
        peer = MessageSource('qq', 'me', 'me', account='bot')
        manager = RunManager(
            self.agent, lambda *_: None, remote=True, grants={peer: frozenset({'spawn_agent', 'read_file'})}
        )
        self.addAsyncCleanup(manager.close)
        key = manager.key(peer)
        manager.submit(key, 'hi', mode='queue')
        await manager.active[key].worker
        self.assertEqual(self.parents[0][1], {'read_file'})

    async def test_control_readback(self):
        self.open()
        self.entries = [spawn('a.md'), ('wait_agent', {}), ('list_agents', {})]
        await self.start()
        self.assertEqual(self.rows(), [('COMPLETED',)])
        self.assertEqual(
            self.db.execute("SELECT count(*) FROM operations WHERE state='SUCCEEDED'").fetchone(), (3,)
        )
        self.assertEqual(self.db.execute('SELECT calls FROM delegations').fetchone(), (2,))

    async def test_wait_any_and_cancel_running(self):
        self.open()
        self.stall = True
        self.entries = [spawn('a.md'), spawn('b.md'), ('wait_agent', {'mode': 'any'})]
        original = self.model

        async def control(messages, **opts):
            if messages[-1]['role'] == 'tool' and messages[-1]['tool_call_id'] == '2':
                reports = json.loads(messages[-1]['content'].splitlines()[0])
                self.assertEqual([r['state'] for r in reports], ['COMPLETED', 'RUNNING'])
                return calls(('cancel_agent', dict(child_id=reports[1]['id'])))
            return await original(messages, **opts)

        self.agent.loop.model = control
        await self.start()
        self.assertEqual(self.rows(), [('COMPLETED',), ('CANCELLED',)])
        self.assertEqual(self.active, 0)
        self.assertEqual(self.db.execute('SELECT a FROM turns').fetchone(), ('summary',))

    async def test_terminal_cancel_one(self):
        self.open()
        self.stall = True
        self.m.submit(self.key, 'check')
        await asyncio.wait_for(self.started.wait(), 1)
        uid = self.db.execute('SELECT id FROM delegations ORDER BY rowid LIMIT 1 OFFSET 1').fetchone()[0]
        self.m.control(self.key, '/cancel-agent', uid)
        await self.drain()
        self.assertEqual(self.rows(), [('COMPLETED',), ('CANCELLED',), ('COMPLETED',)])

    async def test_limited_tokens(self):
        self.open(limits=Limits(tokens=50000))
        await self.start()
        self.assertEqual(self.rows(), [('COMPLETED',)] * 3)
        self.assertEqual(self.db.execute('SELECT tokens FROM runs WHERE parent_run_id IS NULL').fetchone(), (120,))

    async def test_failed_branch_charges_its_hold_not_the_whole_slice(self):
        self.open(limits=Limits(tokens=50000))
        self.branch_failure = True
        self.m.submit(self.key, 'check')
        run = self.m.active[self.key]
        await self.drain()
        cost, held = self.db.execute("SELECT sum(tokens),sum(state='HELD') FROM budget_holds").fetchone()
        self.assertEqual(held, 1)
        self.assertEqual(run.budget.usage.total, cost)
        self.assertEqual(self.db.execute('SELECT tokens FROM runs WHERE id=?', (run.id,)).fetchone(), (cost,))
        for actual, recorded in self.db.execute('''SELECT r.tokens,sum(h.tokens) FROM runs r
                JOIN budget_holds h ON h.actor_run_id=r.id WHERE r.parent_run_id=? GROUP BY r.id''', (run.id,)):
            self.assertEqual(actual, recorded)
