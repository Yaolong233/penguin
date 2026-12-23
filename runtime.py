"""Durable task/run journal. All SQLite transitions run on the owning event loop."""

import asyncio
from contextvars import ContextVar
import json
import os
import time
from uuid import uuid4

from budget import Limits
from loop_guard import POLICIES, DEFAULT


CURRENT_RUN = ContextVar('penguin_run', default=None)


def cancellation_requested():
    run = CURRENT_RUN.get()
    return bool(run and run.cancel_signal.is_set())


def operation_id():
    """Stable ID for the active tool operation. No implicit retry or rollback."""
    run = CURRENT_RUN.get()
    return run.current_op if run else None


def spawn_child(coro, *, required=True):
    """Required children must finish successfully before the answer can be committed."""
    run = CURRENT_RUN.get()
    if not run or run.requested or run.children_closed:
        coro.close()
        raise RuntimeError('没有可接收子任务的运行实例')
    child = asyncio.create_task(coro)
    run.children[child] = required
    return child


LIVE = ('RUNNING', 'PAUSING', 'CANCELLING')
RESUMABLE = ('PAUSED', 'INTERRUPTED')
REASONS = {
    '迭代次数': 'ITERATION_LIMIT',
    '工具调用次数': 'TOOL_LIMIT',
    'Token': 'TOKEN_LIMIT',
    '时间': 'TIME_LIMIT',
    '上下文': 'CONTEXT_LIMIT',
    '循环保护': 'LOOP_GUARD',
    '轮询等待': 'POLL_TIMEOUT',
}


def encode(value):
    return json.dumps(value, ensure_ascii=False)


def initialize(db):
    db.executescript("""
    CREATE TABLE IF NOT EXISTS tasks(
        id TEXT PRIMARY KEY, scope TEXT NOT NULL, session TEXT NOT NULL,
        status TEXT NOT NULL, phase TEXT, reason TEXT, outcome TEXT DEFAULT 'UNKNOWN',
        kind TEXT DEFAULT 'foreground', parent TEXT, limits_json TEXT NOT NULL,
        updated REAL NOT NULL, pid INTEGER, retries INTEGER DEFAULT 0, version INTEGER DEFAULT 1,
        answer TEXT, guard TEXT, held INTEGER DEFAULT 0);
    CREATE INDEX IF NOT EXISTS tasks_by_scope ON tasks(scope,session,status);
    CREATE UNIQUE INDEX IF NOT EXISTS one_foreground ON tasks(scope,session)
        WHERE status IN ('RUNNING','PAUSING','CANCELLING') AND kind='foreground';
    CREATE TABLE IF NOT EXISTS task_inputs(
        id TEXT PRIMARY KEY, task TEXT NOT NULL, received REAL NOT NULL, text TEXT NOT NULL);
    CREATE INDEX IF NOT EXISTS inputs_by_task ON task_inputs(task);
    CREATE TABLE IF NOT EXISTS task_runs(
        id TEXT PRIMARY KEY, task TEXT NOT NULL, started REAL NOT NULL, elapsed REAL DEFAULT 0,
        iterations INTEGER DEFAULT 0, calls INTEGER DEFAULT 0, tools INTEGER DEFAULT 0,
        tokens INTEGER DEFAULT 0, incomplete INTEGER DEFAULT 0, reason TEXT, result_key TEXT);
    CREATE INDEX IF NOT EXISTS runs_by_task ON task_runs(task);
    CREATE TABLE IF NOT EXISTS task_ops(
        id TEXT PRIMARY KEY, task TEXT NOT NULL, run TEXT NOT NULL, batch INTEGER NOT NULL,
        call_id TEXT NOT NULL, name TEXT NOT NULL, args TEXT NOT NULL, state TEXT NOT NULL,
        result TEXT, model_text TEXT, ref TEXT);
    CREATE TABLE IF NOT EXISTS tool_decisions(
        op TEXT PRIMARY KEY, code TEXT, decision TEXT NOT NULL, created REAL NOT NULL, decided REAL);
    CREATE INDEX IF NOT EXISTS ops_by_task ON task_ops(task);
    """)


def usage(db, task):
    return db.execute(
        """SELECT coalesce(sum(iterations),0),coalesce(sum(tools),0),
        coalesce(sum(tokens),0),coalesce(sum(elapsed),0),coalesce(max(incomplete),0)
        FROM task_runs WHERE task=?""",
        (task,),
    ).fetchone()


def remaining(db, task, extra=None):
    stored = json.loads(db.execute('SELECT limits_json FROM tasks WHERE id=?', (task,)).fetchone()[0])
    for k, v in (extra or {}).items():
        if k not in stored or stored[k] is None or not isinstance(v, int) or v <= 0:
            raise ValueError('只能给已有上限追加正整数额度')
        stored[k] += v
    available = stored.copy()
    for k, used in zip(('iterations', 'tools', 'tokens', 'seconds'), usage(db, task)):
        if stored[k] is not None:
            available[k] -= used
            if available[k] <= 0:
                raise ValueError(f'{k} 额度不足，请显式追加，例如 /continue {task} {k}=10')
    return Limits(**available), stored


def policy_for(agent, name):
    return (agent.loop.policies or {}).get(name, POLICIES.get(name, DEFAULT))


def recover(db, scope):
    # Never take over another live CLI process.
    for task, status, pid, reason in db.execute(
        """SELECT id,status,pid,reason FROM tasks
            WHERE scope=? AND status IN ('RUNNING','PAUSING','CANCELLING')""",
        (scope,),
    ).fetchall():
        if pid:
            try:
                os.kill(pid, 0)
                continue
            except PermissionError:
                continue
            except ProcessLookupError:
                pass
        with db:
            final = {'CANCELLING': 'CANCELLED', 'PAUSING': 'PAUSED'}.get(status, 'INTERRUPTED')
            cause = reason if status != 'RUNNING' and reason else 'PROCESS_CRASH'
            changed = db.execute(
                """UPDATE tasks SET status=?,reason=?,pid=NULL
                WHERE id=? AND status=? AND pid IS ?""",
                (final, cause, task, status, pid),
            ).rowcount
            if changed:
                db.execute("""UPDATE tool_decisions SET decision='CANCELLED',decided=?
                    WHERE decision='WAITING' AND op IN (SELECT id FROM task_ops WHERE task=?)""",
                           (time.time(), task))
                db.execute("UPDATE task_ops SET state='UNKNOWN' WHERE task=? AND state='RUNNING'", (task,))
                db.execute("UPDATE task_ops SET state='CANCELLED' WHERE task=? AND state='PENDING'", (task,))
                db.execute(
                    """UPDATE task_runs SET reason=?,incomplete=1
                    WHERE task=? AND reason IS NULL""",
                    (cause, task),
                )


class Run:
    def __init__(self, manager, key, task, limits):
        self.manager, self.key, self.task = manager, key, task
        self.context_key = key
        self.db = manager.db
        self.id = uuid4().hex
        self.limits = limits
        self.worker_started = False
        self.worker = self.model = self.timer = None
        self.requested = None
        self.phase = 'PREPARING'
        self.budget = self.guard = self.policy = None
        self.reason = None
        self.cancel_signal = asyncio.Event()
        self.current_op = None
        self.review = None
        self.review_blocked = False
        self.waiting = []
        self.redirected = False
        self.consumed = ''
        self.children = {}
        self.children_closed = False
        self.started = time.monotonic()

    @property
    def accepting(self):
        return not self.requested and not self.children_closed and self.phase != 'FINALIZING'

    def _collect_children(self):
        for child in list(self.children):
            if not child.done():
                continue
            required = self.children.pop(child)
            if child.cancelled() or child.exception() is not None:
                if required:
                    self.reason = 'CHILD_ERROR'
                    raise RuntimeError('必要子任务未成功完成，任务已中断。')
                self.manager.notify(self.key, f'[{self.task}] 可选子任务未成功完成。')

    async def join_children(self):
        while self.children:
            timeout = None if self.limits.seconds is None else max(0, self.budget.remaining(True))
            done, _ = await asyncio.wait(self.children, timeout=timeout, return_when=asyncio.FIRST_COMPLETED)
            self.check()
            if not done and self.children:
                if any(self.children.values()):
                    self.reason = 'CHILD_TIMEOUT'
                    raise RuntimeError('等待必要子任务超时，任务已中断。')
                self.manager.notify(self.key, f'[{self.task}] 可选子任务已超时，正在取消。')
                await self.close_children()
        self.children_closed = True

    async def close_children(self):
        self.children_closed = True
        if self.children:
            for child in self.children:
                child.cancel()
            await asyncio.gather(*self.children, return_exceptions=True)
            self.children.clear()

    def check(self):
        if self.requested:
            raise asyncio.CancelledError()
        # Stop at the next safe boundary, before planning another operation.
        if self.children:
            self._collect_children()

    def update(self):
        if self.budget:
            b = self.budget
            self.db.execute(
                """UPDATE task_runs SET elapsed=?,iterations=?,calls=?,tools=?,tokens=?,
                incomplete=? WHERE id=?""",
                (
                    time.monotonic() - self.started,
                    b.iterations,
                    b.models,
                    b.tools,
                    b.usage.total,
                    int(b.usage.incomplete),
                    self.id,
                ),
            )
        self.db.execute('UPDATE tasks SET phase=?,updated=? WHERE id=?', (self.phase, time.time(), self.task))

    def at(self, phase):
        self.check()
        self.phase = phase
        with self.db:
            self.update()

    def inputs(self):
        return '\n\n'.join(
            row[0]
            for row in self.db.execute(
                'SELECT text FROM task_inputs WHERE task=? ORDER BY rowid', (self.task,)
            )
        )

    def add(self, text, redirect, mid, received):
        with self.db:
            self.db.execute('INSERT INTO task_inputs VALUES (?,?,?,?)', (mid, self.task, received, text))
        self.waiting.append(text)
        if self.review and not self.review.response.done():
            self.review.response.set_result('SUPERSEDED')
        if redirect and self.model and self.phase == 'THINKING':
            self.redirected = True
            self.model.cancel()

    def inject(self, messages):
        self.check()
        for text in self.waiting:
            messages.append(dict(role='user', content=text))
            self.consumed += '\n\n' + text
        self.waiting.clear()
        self.redirected = False

    async def generate(self, coro):
        self.model = asyncio.create_task(coro)
        try:
            return await self.model
        except asyncio.CancelledError:
            if (
                self.waiting
                and not self.requested
                and not getattr(asyncio.current_task(), 'cancelling', lambda: 0)()
            ):
                self.budget.usage.incomplete = True
                return None
            raise
        finally:
            self.model = None

    def plan(self, reply):
        self.check()
        ops = []
        with self.db:
            for index, call in enumerate(reply['tool_calls']):
                op = uuid4().hex
                ops.append(op)
                fn = call['function']
                self.db.execute(
                    """INSERT INTO task_ops(id,task,run,batch,call_id,name,args,state,model_text)
                    VALUES (?,?,?,?,?,?,?,'PENDING',?)""",
                    (
                        op,
                        self.task,
                        self.id,
                        self.budget.iterations,
                        call['id'],
                        fn['name'],
                        fn['arguments'],
                        reply['content'] if not index else None,
                    ),
                )
            self.update()
        return ops

    def start_tool(self, op, policy):
        self.check()
        self.current_op, self.policy, self.phase = op, policy, 'EXECUTING_TOOL'
        with self.db:
            self.db.execute("UPDATE task_ops SET state='RUNNING' WHERE id=?", (op,))
            self.update()

    def record(self, op, state, text, ref=None):
        with self.db:
            self.db.execute('UPDATE task_ops SET state=?,result=?,ref=? WHERE id=?', (state, text, ref, op))
            self.update()
        self.current_op = self.policy = None
        self.check()

    def interrupt(self, reason):
        if self.requested == 'USER_STOP' or (self.requested and reason != 'USER_STOP'):
            return
        self.requested = reason
        self.cancel_signal.set()
        status = 'CANCELLING' if reason == 'USER_STOP' else 'PAUSING'
        with self.db:
            self.db.execute('UPDATE tasks SET status=?,reason=? WHERE id=?', (status, reason, self.task))
        for child in list(self.children):
            child.cancel()
        if self.current_op is None or self.policy.cancellable:
            if self.worker and self.worker_started and not getattr(self.worker, 'cancelling', lambda: 0)():
                self.worker.cancel()
        if self.timer is None:
            self.timer = asyncio.create_task(self._monitor())

    async def _monitor(self):
        await asyncio.sleep(5)
        if self.requested == 'USER_STOP' and self.current_op and self.policy.terminate:
            try:
                await asyncio.wait_for(self.policy.terminate(self.current_op), timeout=3)
            except (OSError, RuntimeError, TimeoutError, asyncio.TimeoutError):
                self.manager.notify(self.key, '未确认工具退出，将继续追踪。')
        await asyncio.sleep(3)
        self.manager.notify(self.key, f'{self.task} 仍在清理，未启动后续操作。')

    def finish(self, status, reason, answer=None):
        # Caller may commit the final conversation row in this same transaction.
        self.update()
        self.db.execute(
            """UPDATE task_ops SET state='UNKNOWN'
            WHERE run=? AND state='RUNNING'""",
            (self.id,),
        )
        self.db.execute(
            """UPDATE task_ops SET state='CANCELLED'
            WHERE run=? AND state='PENDING'""",
            (self.id,),
        )
        self.db.execute('UPDATE task_runs SET reason=? WHERE id=?', (reason, self.id))
        self.db.execute(
            """UPDATE tasks SET status=?,reason=?,pid=NULL,answer=?,updated=?
            WHERE id=?""",
            (status, reason, answer, time.time(), self.task),
        )

    def completed(self, result):
        status = 'COMPLETED' if result.stop_reason == 'completed' else 'INTERRUPTED'
        self.finish(status, self.reason or 'NORMAL', result.text)

    def ended(self, error=False):
        if self.requested == 'USER_STOP':
            status, reason = 'CANCELLED', 'USER_STOP'
        elif self.requested == 'USER_PAUSE':
            status, reason = 'PAUSED', 'USER_PAUSE'
        elif self.requested:
            status, reason = 'INTERRUPTED', self.requested
        elif error:
            status = 'FAILED' if self.phase == 'PREPARING' else 'INTERRUPTED'
            reason = 'TOOL_ERROR' if self.current_op else 'MODEL_ERROR'
            if self.reason in ('CHILD_ERROR', 'CHILD_TIMEOUT'):
                status, reason = 'INTERRUPTED', self.reason
        else:
            status, reason = 'INTERRUPTED', 'SYSTEM_SHUTDOWN'
        with self.db:
            self.finish(status, reason)

    def snapshot(self):
        # Reconstruct from the journal, without replaying tool plans as commands.
        count = self.db.execute('SELECT COUNT(*) FROM task_ops WHERE task=?', (self.task,)).fetchone()[0]
        if not count:
            return {}
        ops = self.db.execute(
            """SELECT id,name,args,state,result,ref,model_text FROM task_ops
            WHERE task=? ORDER BY rowid DESC""",
            (self.task,),
        )
        tail, used = [], 0
        for op, name, args, state, result, ref, caption in ops:
            data = dict(operation=op, tool=name, args=args[:600], status=state)
            if caption:
                data['note'] = caption[:400]
            if result is not None:
                data['result'] = result[:1200]
                if ref:
                    data['ref'] = ref
            size = len(encode(data))
            if used + size > 16000:
                break
            used += size
            tail.append(data)
        return {
            '已记录操作数': count,
            '最近操作': tail[::-1],
            '恢复说明': '根据原要求、补充和已完成结果继续。核实环境变化，不重复已完成操作。未知结果先核实。',
        }

    def restore_guard(self, guard):
        self.guard = guard
        saved = self.db.execute('SELECT guard FROM tasks WHERE id=?', (self.task,)).fetchone()[0]
        if saved:
            guard.restore(json.loads(saved))

    def save_guard(self):
        with self.db:
            self.db.execute('UPDATE tasks SET guard=? WHERE id=?', (encode(self.guard.snapshot()), self.task))
            self.update()

    def lookup(self, key, index):
        row = self.db.execute(
            'SELECT result FROM task_ops WHERE task=? AND ref=?', (self.task, f'{key}:{index}')
        ).fetchone()
        if row:
            return row[0]
        return self.manager.sessions.lookup_result(*self.context_key, key, index)
