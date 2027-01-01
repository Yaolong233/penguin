import asyncio
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from agent import CLI, MessageSource, SessionManager
from assistant import make_agent, Workspace
from budget import Limits
from loop_guard import ToolPolicy
from runtime import usage
from run_manager import RunManager, Channel


def answer(text='完成'):
    return dict(
        message=dict(content=text), finish_reason='stop', usage=dict(prompt_tokens=70, completion_tokens=10)
    )


def tools(*names):
    return dict(
        message=dict(
            content=None,
            reasoning_content='DO_NOT_STORE',
            tool_calls=[
                dict(id=str(i), function=dict(name=name, arguments='{}')) for i, name in enumerate(names)
            ],
        ),
        finish_reason='tool_calls',
        usage=dict(prompt_tokens=20, completion_tokens=10),
    )


class Tasks(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.ws = Workspace(self.root)
        self.log, self.requests = [], []
        self.signal = asyncio.Event()
        self.wait = asyncio.Event()

    def open(self, model, channels=None, **options):
        self.sessions = SessionManager(self.root / 'db', self.ws)
        self.db = self.sessions.db
        self.addCleanup(self.db.close)
        self.agent = make_agent(
            self.sessions, self.ws, model, config_dir=self.root / 'none', trace=lambda _: None, **options
        )
        self.m = RunManager(self.agent, lambda k, t: self.log.append(t), channels)
        self.addAsyncCleanup(self.m.close)
        self.key = self.m.key(CLI)

    async def wait_for(self, event):
        await asyncio.wait_for(event.wait(), 2)

    async def settle(self):
        async def drain():
            while self.m.active:
                await asyncio.gather(*(r.worker for r in list(self.m.active.values())))

        await asyncio.wait_for(drain(), 3)

    async def busy(self, messages, **opts):
        self.requests.append(messages.copy())
        self.signal.set()
        await self.wait.wait()
        return answer()

    def command(self, cmd, arg=''):
        return self.m.control(self.key, cmd, arg)

    async def test_local_controls_do_not_redirect_or_pollute_inputs(self):
        self.open(self.busy)

        def say(text):
            return self.m.user_text(self.key, text)

        say('总结目录')
        await self.wait_for(self.signal)
        task = self.m.active[self.key].timeline_id
        self.assertIn(task, say('做到哪了？'))
        self.assertIn('仍在处理', say('继续'))
        say('请暂停一下！')
        await self.settle()
        self.assertIn('PAUSED', say('任务状态'))
        self.assertIn('--online', self.m.user_text(self.key, '继续', online=False))
        self.assertIn(task, say('继续'))
        self.signal.clear()
        await self.wait_for(self.signal)
        say('取消当前任务')
        await self.settle()
        self.assertIn('CANCELLED', say('查看任务进度'))
        self.assertEqual(len(self.requests), 2)
        self.assertEqual(self.db.execute('SELECT text FROM inputs').fetchall(), [('总结目录',)])

    async def test_control_terms_inside_messages_are_literal(self):
        self.open(self.busy)
        self.wait.set()
        for text in ('继续讲上一节', '不要取消当前任务', '“暂停一下”', '暂停一下？', '继续'):
            self.m.user_text(self.key, text)
            await self.settle()
            self.assertEqual(text, self.sessions.recent(CLI)[-2]['content'])

    async def test_older_pause_does_not_intercept_followup(self):
        self.open(self.busy)
        self.m.submit(self.key, '旧任务')
        await self.wait_for(self.signal)
        task = self.m.active[self.key].timeline_id
        self.m.user_text(self.key, '暂停')
        await self.settle()
        self.wait.set()
        self.m.user_text(self.key, '新任务')
        await self.settle()
        self.assertIn('开始任务', self.m.user_text(self.key, '继续'))
        await self.settle()
        self.assertIn(task, self.m.user_text(self.key, '继续刚才的任务'))
        await self.settle()

    async def test_multiple_pauses_require_selection(self):
        self.open(self.busy)
        for text in ('第一件事', '第二件事'):
            self.signal.clear()
            self.m.submit(self.key, text)
            await self.wait_for(self.signal)
            self.m.user_text(self.key, '先停一下')
            await self.settle()
        with self.assertRaisesRegex(ValueError, '指定任务 ID'):
            self.m.user_text(self.key, '继续')
        self.assertFalse(self.m.active)

    async def test_redirect_discards_late_plan(self):
        async def model(messages, **opts):
            if not self.signal.is_set():
                self.signal.set()
                try:
                    await self.wait.wait()
                except asyncio.CancelledError:
                    return tools('find_files')
            return answer()

        self.open(model)
        self.m.submit(self.key, '找文件')
        await self.wait_for(self.signal)
        self.m.submit(self.key, '不用查了')
        await self.settle()
        self.assertEqual(self.db.execute('SELECT count(*) FROM operations').fetchone()[0], 0)
        self.assertIn('COMPLETED', self.command('/status'))

    async def test_steer_and_redirect(self):
        self.open(self.busy)
        self.m.submit(self.key, '研究')
        await self.wait_for(self.signal)
        self.command('/steer', '聚焦记忆')
        self.signal.clear()
        self.m.submit(self.key, '改成聚焦感知')
        await self.wait_for(self.signal)
        self.assertIn('聚焦记忆', str(self.requests[-1]))
        self.assertIn('改成聚焦感知', str(self.requests[-1]))
        self.assertEqual(len(self.requests), 2)
        self.wait.set()
        await self.settle()
        self.assertIn('聚焦感知', self.sessions.recent(CLI)[0]['content'])
        self.assertIn('COMPLETED', self.command('/status'))

    async def test_steer_during_final_text(self):
        self.open(self.busy)
        self.m.submit(self.key, '研究')
        await self.wait_for(self.signal)
        self.command('/steer', '重点')
        self.wait.set()
        await self.settle()
        self.assertEqual(len(self.requests), 2)
        self.assertEqual(self.requests[-1][-1]['content'], '重点')

    async def test_shutdown_after_completion_does_not_reopen_task(self):
        done = asyncio.Event()
        self.open(self.busy)
        self.wait.set()
        self.m.on_result = lambda result: done.set()
        self.m.submit(self.key, 'hello')
        await self.wait_for(done)
        await self.m.close()
        self.assertEqual(self.db.execute('SELECT status,reason FROM run_heads_view').fetchone(), ('COMPLETED', 'NORMAL'))
        self.assertEqual(self.db.execute('SELECT count(*) FROM turns').fetchone(), (1,))

    async def test_extraction_accounted_once_after_completion(self):
        self.open(self.busy, llm_memory=True)
        self.wait.set()
        self.m.submit(self.key, '企鹅是本地运行的个人助手。请介绍这个项目。')
        await self.settle()
        await asyncio.gather(*self.agent.extractor.running)
        self.assertEqual(self.db.execute('SELECT calls,tokens FROM runs WHERE parent_run_id IS NULL').fetchone(), (2, 160))

    async def test_pause_resume_restart(self):
        async def model(messages, **opts):
            if not self.requests:
                self.requests.append(messages)
                return tools('find_files')
            return await self.busy(messages)

        self.open(model)
        self.m.submit(self.key, '找文件')
        await self.wait_for(self.signal)
        task = self.m.active[self.key].timeline_id
        self.command('/pause')
        await self.settle()
        self.assertEqual(self.m.rows(self.key)[0][1], 'PAUSED')
        held, = self.db.execute("SELECT tokens FROM budget_holds WHERE state='HELD'").fetchone()
        self.assertGreater(held, 0)
        self.assertEqual(usage(self.db, task)[:3], (2, 1, 30 + held))
        self.assertFalse(self.sessions.recent(CLI))
        self.open(self.busy)
        self.assertIn('PAUSED', self.m.startup(self.key, True))
        self.assertFalse(self.m.active)
        self.wait.set()
        self.command('/continue')
        await self.settle()
        self.assertIn('SUCCEEDED', str(self.requests[-1]))
        self.assertNotIn('DO_NOT_STORE', str(self.requests[-1]))
        self.assertEqual(usage(self.db, task)[:3], (3, 1, 110 + held))
        self.assertEqual(self.db.execute('SELECT count(*) FROM runs WHERE parent_run_id IS NULL').fetchone()[0], 2)

    async def test_stop_and_fifo(self):
        self.open(self.busy)
        self.m.submit(self.key, 'a')
        await self.wait_for(self.signal)
        self.command('/queue', 'b')
        self.command('/queue', 'c')
        self.command('/stop')
        await self.settle()
        self.assertEqual(len(self.requests), 1)
        self.assertEqual(len(self.m.pending(self.key)), 2)
        with self.assertRaises(ValueError):
            self.command('/continue')
        self.wait.set()
        self.command('/queue', 'resume')
        await self.settle()
        self.assertEqual([m['content'] for m in self.sessions.recent(CLI)[::2]], ['b', 'c'])

    async def test_finish_first(self):
        async def model(messages, **kwargs):
            return tools('write', 'second')

        self.open(model)

        async def execute(name, args):
            self.log.append(name)
            self.signal.set()
            await self.wait.wait()
            return 'saved'

        self.agent.loop.execute = execute
        self.m.submit(self.key, 'write')
        await self.wait_for(self.signal)
        self.command('/pause')
        await asyncio.sleep(0)
        self.assertIn('PAUSING', self.command('/status'))
        self.wait.set()
        await self.settle()
        self.assertNotIn('second', self.log)
        self.assertEqual(
            list(self.db.execute('SELECT state FROM operations ORDER BY rowid')),
            [('SUCCEEDED',), ('CANCELLED',)],
        )

    async def test_unknown_blocks_resume(self):
        async def model(messages, **kwargs):
            return tools('send')

        self.open(model, policies={'send': ToolPolicy(cancellable=True, side_effect=True)})

        async def execute(name, args):
            self.signal.set()
            await self.wait.wait()

        self.agent.loop.execute = execute
        self.m.submit(self.key, 'send')
        await self.wait_for(self.signal)
        self.command('/pause')
        await self.settle()
        self.assertIn('UNKNOWN', self.command('/status'))
        from services import LocalService
        service = LocalService(self.m, online=True)
        uid = service.snapshot('main').foreground.run_id
        self.assertEqual(service.run_controls('main', uid)['blocked_reason'], 'UNKNOWN_OPERATION')
        with self.assertRaisesRegex(ValueError, '未知'):
            self.command('/continue')

    async def test_isolation(self):
        self.open(self.busy)
        other = self.m.key(MessageSource('qq', 'other', 'room'))
        self.m.submit(self.key, 'a')
        self.m.submit(other, 'b', mode='queue')
        await self.wait_for(self.signal)
        with self.assertRaises(ValueError):
            self.command('/stop', self.m.active[other].timeline_id)
        self.command('/stop', 'all')
        self.assertIsNone(self.m.active[other].requested)
        self.wait.set()
        await self.settle()
        self.assertEqual(self.m.rows(other)[0][1], 'COMPLETED')

    async def test_budget_requires_explicit_addition(self):
        async def model(messages, **opts):
            if opts['tools'] and not self.requests:
                self.requests.append(messages)
                return tools('find_files')
            return answer()

        self.open(model, limits=Limits(iterations=1))
        self.m.submit(self.key, 'a')
        await self.settle()
        self.assertIn('ITERATION_LIMIT', self.command('/status'))
        with self.assertRaisesRegex(ValueError, '额度不足'):
            self.command('/continue')
        self.command('/continue', 'iterations=2')
        await self.settle()
        self.assertIn('COMPLETED', self.command('/status'))

    async def test_early_stop_and_reset(self):
        self.open(self.busy)
        self.m.submit(self.key, 'a')
        self.command('/stop')
        await self.settle()
        self.assertFalse(self.requests)
        self.assertIn('CANCELLED', self.command('/status'))
        self.m.submit(self.key, 'b')
        self.command('/pause')
        await self.settle()
        self.m.reset(self.key)
        with self.assertRaises(ValueError):
            self.command('/continue')

    async def test_merge_and_control_bypass(self):
        self.open(self.busy, channels={'cli': Channel('steer', 0.02, 0.05)})
        self.m.submit(self.key, 'a', message_id='one')
        self.m.submit(self.key, 'b', message_id='two')
        await self.wait_for(self.signal)
        self.assertIn('a\n\nb', self.requests[0][-1]['content'])
        self.assertEqual(
            list(self.db.execute('SELECT id FROM inputs ORDER BY rowid')), [('one',), ('two',)]
        )
        self.command('/stop')
        await self.settle()

    async def test_crash_recovery_and_restart_limit(self):
        self.open(self.busy)
        self.m.submit(self.key, 'a')
        await self.wait_for(self.signal)
        await self.m.close()
        task = self.m.rows(self.key)[0][0]
        # Simulate a crash before the original shutdown transaction committed.
        self.db.execute('DELETE FROM run_checkpoints')
        self.db.execute("UPDATE runs SET status='RUNNING',reason=NULL,pid=NULL,ended=NULL")
        self.db.commit()
        self.open(self.busy)
        self.assertIn('PROCESS_CRASH', self.m.startup(self.key))
        self.assertFalse(self.m.active)
        self.db.execute('UPDATE runs SET retries=3')
        self.db.commit()
        self.open(self.busy)
        self.assertIn('未自动执行', self.m.startup(self.key, True))
        self.assertFalse(self.m.active)
        self.db.execute('UPDATE runs SET retries=0')
        self.db.commit()
        self.open(self.busy)
        self.wait.set()
        self.m.startup(self.key, True)
        await self.settle()
        self.assertEqual(self.m.rows(self.key)[0][:2], (task, 'COMPLETED'))

    async def test_pause_cascades_and_uses_distinct_operations(self):
        from runtime import operation_id, spawn_child

        finished = asyncio.Event()

        async def child():
            try:
                await self.wait.wait()
            finally:
                finished.set()

        async def model(messages, **opts):
            return tools('find_files', 'find_files')

        self.open(model)

        async def execute(name, args):
            self.assertTrue(operation_id())
            spawn_child(child())
            await asyncio.sleep(0)
            self.signal.set()
            await self.wait.wait()

        self.agent.loop.execute = execute
        self.m.submit(self.key, 'child')
        await self.wait_for(self.signal)
        self.command('/pause')
        await self.settle()
        self.assertTrue(finished.is_set())
        self.assertEqual(self.db.execute('SELECT count(distinct id) FROM operations').fetchone()[0], 2)
        self.assertEqual(
            [s for (s,) in self.db.execute('SELECT state FROM operations ORDER BY rowid')],
            ['UNKNOWN', 'CANCELLED'],
        )

    async def test_guard_counters_survive_pause(self):
        async def model(messages, **opts):
            self.requests.append(messages)
            if len(self.requests) == 5:
                self.signal.set()
                await self.wait.wait()
            if len(self.requests) > 6:
                return answer()
            return tools('find_files')

        self.open(model)
        self.m.submit(self.key, 'loop')
        await self.wait_for(self.signal)
        self.command('/pause')
        await self.settle()
        self.command('/continue')
        await self.settle()
        self.assertIn('blocked', str(self.requests[-1]))
        self.assertEqual(self.db.execute('SELECT sum(tools) FROM runs WHERE parent_run_id IS NULL').fetchone()[0], 4)

    async def test_queue_persisted_until_explicit_resume(self):
        self.open(self.busy)
        self.m.submit(self.key, 'first')
        await self.wait_for(self.signal)
        self.command('/queue', 'next')
        await self.m.close()
        self.open(self.busy)
        self.assertIn('队列暂停', self.m.startup(self.key, True))
        self.assertFalse(self.m.active)
        self.wait.set()
        self.command('/queue', 'resume')
        await self.settle()
        self.assertIn('next', self.requests[-1][-1]['content'])

    async def test_background_isolated_while_foreground_answers(self):
        async def model(messages, **opts):
            self.requests.append(messages.copy())
            if '后台目标' in messages[-1]['content']:
                self.signal.set()
                await self.wait.wait()
                return answer('独立报告')
            return answer('聊天回复')

        self.open(model)
        self.m.submit(self.key, '私有聊天')
        await self.settle()
        task = self.command('/bg', '后台目标').split()[-1]
        await self.wait_for(self.signal)
        self.assertNotIn('私有聊天', str(self.requests[-1]))
        self.assertIn('RUNNING', self.command('/status', task))
        self.assertNotIn(task, self.command('/status'))
        self.m.submit(self.key, '另一个问题')
        await self.settle()
        self.assertNotIn('后台目标', str(self.requests[-1]))
        self.assertIn(task, self.m.jobs)
        self.wait.set()
        await asyncio.wait_for(self.m.jobs[task].worker, 2)
        self.assertIn('/result ' + task, self.log[-1])
        self.assertNotIn('独立报告', str(self.log))
        self.assertEqual(self.command('/result', task), '独立报告')
        self.assertNotIn('独立报告', str(self.sessions.recent(CLI)))
        self.assertEqual(self.sessions.list_sessions(CLI), ['main'])

    async def test_background_controls_and_owner(self):
        self.open(self.busy)
        task = self.command('/bg', '报告').split()[-1]
        await self.wait_for(self.signal)
        other = (CLI, self.sessions.create(CLI, 'other'))
        for cmd in ('/result', '/stop', '/continue', '/pause', '/status'):
            with self.assertRaises(ValueError):
                self.m.control(other, cmd, task)
        self.assertNotIn(task, self.m.control(other, '/jobs'))
        self.sessions.switch(CLI, self.key[1])
        with self.assertRaises(ValueError):
            self.m.reset(self.key)
        self.m.submit(self.key, '前台任务')
        self.command('/pause', task)
        await self.m.jobs[task].worker
        self.assertIn('PAUSED', self.command('/jobs'))
        self.assertIn(self.key, self.m.active)
        resumed = self.command('/continue', task).split()[-1]
        self.assertNotEqual(task, resumed)
        with self.assertRaises(ValueError):
            self.command('/stop', task)
        self.command('/stop', resumed)
        await self.m.jobs[resumed].worker
        self.assertIn('CANCELLED', self.command('/jobs'))
        self.assertIn(self.key, self.m.active)
        self.command('/stop')
        await self.settle()
        self.m.reset(self.key)
        self.assertNotIn(task, self.command('/jobs'))
        with self.assertRaises(ValueError):
            self.command('/result', task)

    async def test_background_limit_and_stop_all(self):
        self.open(self.busy)
        for goal in ('第一件', '第二件'):
            self.command('/bg', goal)
        with self.assertRaises(ValueError):
            self.command('/bg', '超出上限')
        self.assertEqual(len(self.m.rows(self.key, 'background')), 2)
        self.m.submit(self.key, '前台')
        self.command('/stop', 'all')
        await asyncio.gather(*(run.worker for run in self.m.jobs.values()))
        await self.settle()
        self.assertFalse(self.m.jobs)
        self.assertEqual(self.command('/jobs').count('CANCELLED'), 2)
        self.assertIn('CANCELLED', self.command('/status'))

    async def test_background_shutdown_is_manual_and_durable(self):
        self.open(self.busy)
        task = self.command('/bg', '重启任务').split()[-1]
        await self.wait_for(self.signal)
        await self.m.close()
        self.open(self.busy)
        self.m.startup(self.key, True)
        self.assertIn(task, self.log[-1])
        self.assertFalse(self.m.jobs)
        self.assertIn('INTERRUPTED', self.command('/jobs'))
        self.wait.set()
        resumed = self.command('/continue', task).split()[-1]
        await self.m.jobs[resumed].worker
        self.assertIn('INTERRUPTED', self.command('/result', task))
        self.assertEqual(self.command('/result', resumed), '完成')
        self.assertEqual(self.db.execute('SELECT context_id FROM background_runs ORDER BY rowid').fetchall(),
                         [(task,), (task,)])
        await self.m.close()
        self.open(self.busy)
        self.assertEqual(self.command('/result', resumed), '完成')

    def second_manager(self):
        sessions = SessionManager(self.root / 'db', self.ws)
        self.addCleanup(sessions.db.close)
        agent = make_agent(sessions, self.ws, self.busy, config_dir=self.root / 'none', trace=lambda _: None)
        manager = RunManager(agent, lambda *_: None)
        self.addAsyncCleanup(manager.close)
        return manager

    async def test_session_selection_belongs_to_terminal(self):
        self.open(self.busy)
        other = self.second_manager()
        other.sessions.create(CLI, 'study')
        self.assertEqual(self.m.key(CLI), self.key)
        self.assertEqual(self.second_manager().key(CLI)[1], 'study')
        self.sessions.create(CLI, 'work')
        self.assertEqual(other.key(CLI)[1], 'study')
        self.assertEqual(self.second_manager().key(CLI)[1], 'work')

    async def test_peer_does_not_hold_queue_or_leave_rejected_input(self):
        self.open(self.busy)
        other = self.second_manager()
        self.m.submit(self.key, 'running')
        await self.wait_for(self.signal)
        self.command('/queue', 'next')
        other.startup(self.key)
        self.assertFalse(self.m.pending(self.key)[0][4])
        with self.assertRaisesRegex(ValueError, '其他'):
            other.submit(self.key, 'rejected')
        for cmd, arg in [('/queue', 'clear'), ('/queue', 'resume'), ('/stop', 'all'), ('/pause', '')]:
            with self.assertRaises(ValueError):
                other.control(self.key, cmd, arg)
        self.assertEqual(len(self.m.pending(self.key)), 1)
        self.assertEqual(
            self.db.execute('SELECT text FROM inputs').fetchall(), [('running',), ('next',)]
        )
        self.wait.set()
        await self.settle()
        self.assertEqual([r['content'] for r in self.sessions.recent(CLI)[::2]], ['running', 'next'])
        other.submit(self.key, 'now available')
        await other.active[self.key].worker

    async def test_late_message_during_child_join_starts_next_turn(self):
        from runtime import spawn_child

        finished = asyncio.Event()

        async def model(messages, **opts):
            self.requests.append(messages.copy())
            if len(self.requests) == 1:
                spawn_child(self.wait.wait())
                finished.set()
            return answer()

        self.open(model)
        self.m.submit(self.key, 'first')
        await self.wait_for(finished)
        for _ in range(5):
            await asyncio.sleep(0)
        self.assertIn('已排队', self.m.user_text(self.key, 'late'))
        with self.assertRaises(ValueError):
            self.command('/steer', 'too late')
        self.wait.set()
        await self.settle()
        self.assertEqual(len(self.requests), 2)
        self.assertNotIn('late', str(self.requests[0]))
        self.assertIn('late', self.requests[1][-1]['content'])
        self.assertEqual([m['content'] for m in self.sessions.recent(CLI)[::2]], ['first', 'late'])

    async def test_required_child_failure_interrupts_and_optional_warns(self):
        from runtime import spawn_child

        async def fail():
            raise ValueError('private detail')

        async def model(messages, **opts):
            if 'optional' in messages[-1]['content']:
                spawn_child(fail(), required=False)
            else:
                spawn_child(fail())
            return answer()

        self.open(model)
        self.m.submit(self.key, 'required')
        await self.settle()
        row = self.m.rows(self.key)[0]
        self.assertEqual((row[1], row[3]), ('INTERRUPTED', 'CHILD_ERROR'))
        self.assertFalse(self.sessions.recent(CLI))
        self.m.submit(self.key, 'optional')
        await self.settle()
        self.assertEqual(self.m.rows(self.key)[0][1], 'COMPLETED')
        self.assertIn('可选子任务', str(self.log))
        self.assertNotIn('private detail', str(self.log))

    async def test_injected_model_malformed_batch_never_planned(self):
        async def model(messages, **opts):
            if messages[-1]['role'] == 'tool':
                return answer()
            result = tools('find_files', 'find_files')
            result['message']['tool_calls'][1]['function']['arguments'] = '{'
            return result

        self.open(model)
        self.m.submit(self.key, 'broken')
        await self.settle()
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM operations').fetchone()[0], 0)
        self.assertFalse(self.sessions.recent(CLI))

    async def test_child_timeout_cancels_work_and_does_not_commit(self):
        from runtime import spawn_child

        cleaned = asyncio.Event()

        async def child():
            try:
                await self.wait.wait()
            finally:
                cleaned.set()

        async def model(messages, **opts):
            spawn_child(child())
            return answer()

        self.open(model, limits=Limits(seconds=0.15))
        self.m.submit(self.key, 'timeout')
        await self.settle()
        self.assertTrue(cleaned.is_set())
        self.assertEqual(self.m.rows(self.key)[0][3], 'CHILD_TIMEOUT')
        self.assertEqual(self.sessions.recent(CLI), [])

    async def test_pause_while_joining_cancels_children_and_resumes(self):
        from runtime import spawn_child

        cleaned = asyncio.Event()

        async def child():
            try:
                self.signal.set()
                await self.wait.wait()
            finally:
                cleaned.set()

        async def model(messages, **opts):
            if not self.signal.is_set():
                spawn_child(child())
            return answer()

        self.open(model)
        self.m.submit(self.key, 'join')
        await self.wait_for(self.signal)
        for _ in range(5):
            await asyncio.sleep(0)
        self.assertEqual(self.m.active[self.key].phase, 'FINALIZING')
        self.command('/pause')
        await self.settle()
        self.assertTrue(cleaned.is_set())
        self.assertEqual(self.m.rows(self.key)[0][1], 'PAUSED')
        self.assertFalse(self.sessions.recent(CLI))
        self.command('/continue')
        await self.settle()
        self.assertEqual(self.m.rows(self.key)[0][1], 'COMPLETED')

    async def test_required_failure_stops_later_tool_calls(self):
        from runtime import spawn_child

        async def fail():
            raise RuntimeError('private')

        async def model(messages, **opts):
            spawn_child(fail())
            await asyncio.sleep(0)
            return tools('find_files')

        self.open(model)
        self.m.submit(self.key, 'check')
        await self.settle()
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM operations').fetchone()[0], 0)
        self.assertEqual(self.m.rows(self.key)[0][3], 'CHILD_ERROR')

    async def test_failed_claim_rolls_back_input_and_task(self):
        import sqlite3

        self.open(self.busy)
        with self.db:
            self.db.execute("""CREATE TRIGGER reject_run BEFORE INSERT ON runs
                            BEGIN SELECT RAISE(ABORT,'test failure'); END""")
        with self.assertRaises(sqlite3.IntegrityError):
            self.m.submit(self.key, 'not accepted')
        self.assertFalse(self.m.active)
        self.assertFalse(self.m.rows(self.key))
        self.assertFalse(self.db.execute('SELECT * FROM inputs').fetchall())

    async def test_reset_rolls_back_history_boundary_if_archive_fails(self):
        import sqlite3

        self.open(self.busy)
        self.wait.set()
        self.m.submit(self.key, 'keep me')
        await self.settle()
        with self.db:
            self.db.execute("""CREATE TRIGGER reject_archive BEFORE UPDATE OF archived ON runs
                            BEGIN SELECT RAISE(ABORT,'test failure'); END""")
        with self.assertRaises(sqlite3.IntegrityError):
            self.m.reset(self.key)
        self.assertEqual(self.sessions.recent(CLI)[0]['content'], 'keep me')
        self.assertEqual(self.m.rows(self.key)[0][1], 'COMPLETED')

    async def test_local_buffer_recovered_after_timer_loss(self):
        self.open(self.busy, channels={'cli': Channel('steer', 60, 60)})
        self.m.submit(self.key, 'first', message_id='one')
        self.m.submit(self.key, 'second', message_id='two')
        self.m.inbox.cancel_timer(self.key)  # simulate loss of the in-process timer
        self.assertFalse(self.db.execute('SELECT 1 FROM run_heads_view').fetchone())
        self.assertFalse(self.db.execute('SELECT 1 FROM runs').fetchone())
        self.open(self.busy)
        self.m.startup(self.key, automatic=True)
        self.assertFalse(self.m.active)
        self.assertTrue(self.m.pending(self.key)[0][4])
        self.wait.set()
        self.command('/queue', 'resume')
        await self.settle()
        self.assertEqual(len(self.requests), 1)
        self.assertIn('first\n\nsecond', self.requests[0][-1]['content'])
        self.assertEqual(self.db.execute('SELECT count(DISTINCT run_id) FROM inputs').fetchone(), (1,))

    async def test_v14_pending_and_buffered_inputs_keep_order_and_handles(self):
        import sqlite3
        from contextlib import closing
        from storage import MIGRATIONS, transaction

        with closing(sqlite3.connect(self.root / 'db')) as db, transaction(db):
            for install in MIGRATIONS[:14]:
                install(db)
            db.execute('PRAGMA user_version=14')
            for index, status in enumerate(('PENDING', 'BUFFERED')):
                batch = f'legacy-{index}'
                db.execute("""INSERT INTO tasks(id,scope,session,status,updated,limits_json)
                              VALUES(?,?,'main',?,0,'{"iterations":10,"tokens":null,"seconds":null,"tools":null}')""",
                           (batch, str(self.ws.root), status))
                db.execute('INSERT INTO task_inputs VALUES(?,?,0,?)', (str(index), batch, batch))
        self.open(self.busy)
        self.m.startup(self.key)
        self.assertEqual([r[0] for r in self.m.pending(self.key)], ['legacy-0', 'legacy-1'])
        self.assertFalse(self.db.execute('SELECT 1 FROM runs').fetchone())
        self.wait.set()
        self.command('/queue', 'resume')
        await self.settle()
        self.assertEqual([m['content'] for m in self.sessions.recent(CLI)[::2]], ['legacy-0', 'legacy-1'])
        self.assertEqual(self.db.execute('SELECT count(DISTINCT run_id) FROM inputs').fetchone(), (2,))
