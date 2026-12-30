"""Durable task/run journal. All SQLite transitions run on the owning event loop."""

import governance
import asyncio
from contextvars import ContextVar
import json
import logging
import os
import sqlite3
import time
from uuid import uuid4

from storage import transaction
from run_journal import HISTORY, revision
from budget import Limits
from loop_guard import POLICIES, DEFAULT


TOOL_ACCESS = ContextVar('penguin_tool_access', default=None)
READ_OPERATION = ContextVar('read_operation', default=None)
CURRENT_RUN = ContextVar('penguin_run', default=None)


def cancellation_requested():
    run = CURRENT_RUN.get()
    return bool(run and run.cancel_signal.is_set())


def operation_id():
    """Stable ID for the active tool operation. No implicit retry or rollback."""
    run = CURRENT_RUN.get()
    return READ_OPERATION.get() or (run.current_op if run else None)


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


def goal_revision(db, task):
    # Ordinary answers clarify the existing goal and retain its plans and reports.
    return db.execute('''SELECT count(*) FROM task_inputs i WHERE i.task=?
        AND NOT EXISTS (SELECT 1 FROM task_questions q WHERE q.task=i.task
                        AND q.answer=i.id AND q.changed=0)''', (task,)).fetchone()[0]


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


def recover(db, scope, *, notify_interruption=False):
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
                db.execute("""UPDATE delegations SET state=? WHERE parent=?
                    AND state IN ('RUNNING','PENDING')""",
                    ('CANCELLED' if final == 'CANCELLED' else 'PENDING', task))
                if notify_interruption and final == 'INTERRUPTED':
                    db.execute("""INSERT INTO deliveries(id,task,scope,session,body)
                        SELECT r.id,t.id,t.scope,t.session,? FROM task_runs r JOIN tasks t ON t.id=r.task
                        WHERE r.task=? AND r.reason IS NULL ORDER BY r.rowid DESC LIMIT 1""",
                        ('任务意外中断，未自动重跑，请联系助手所有者检查运行记录。', task))
                db.execute("""UPDATE tool_decisions SET decision='CANCELLED',decided=?
                    WHERE decision='WAITING' AND op IN (SELECT o.id FROM operations o
                    JOIN task_runs r ON r.id=o.run_id WHERE r.task=? AND r.reason IS NULL)""",
                           (time.time(), task))
                db.execute("""UPDATE operations SET state=CASE state
                    WHEN 'RUNNING' THEN 'UNKNOWN' ELSE 'CANCELLED' END
                    WHERE run_id IN (SELECT id FROM task_runs WHERE task=? AND reason IS NULL)
                    AND state IN ('RUNNING','PENDING')""", (task,))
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
        self.epoch = governance.require_active(self.db)
        self.limits = limits
        self.worker_started = False
        self.worker = self.model = self.timer = None
        self.requested = None
        self.phase = 'PREPARING'
        self.budget = self.guard = self.policy = None
        self.reason = None
        self.cancel_signal = asyncio.Event()
        self.reads = set()
        self.file_versions = {}
        self.current_op = None
        self.review = None
        self.approved = None
        self.review_blocked = False
        self.waiting = []
        self.redirected = False
        self.shared = {}
        self.consumed = ''
        from attachments import evidence
        self.attachments = evidence(self)
        self.narrowed = bool(self.db.execute(
            'SELECT 1 FROM task_questions WHERE task=? AND changed=1', (task,)
        ).fetchone())
        self.question = self.prompt = None
        self.team = None
        self.children = {}
        self.children_closed = False
        self.started = time.monotonic()

    @property
    def accepting(self):
        return not self.shared and not self.attachments and not self.requested and not self.children_closed and self.phase != 'FINALIZING'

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
        if not self.requested:
            try:
                governance.require_active(self.db, self.epoch)
            except ValueError:
                self.requested = 'EMERGENCY_STOP'
                self.cancel_signal.set()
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
            governance.sync_run(self.db, self.id)
        self.db.execute('UPDATE tasks SET phase=?,updated=? WHERE id=?', (self.phase, time.time(), self.task))

    def observe(self, event, state):
        observer = getattr(self.manager.agent, 'observer', None)
        if observer:
            try:
                observer(dict(event=event, state=state, task=self.task, run=self.id))
            except Exception:
                logging.warning('忽略观察器异常')

    def at(self, phase):
        self.check()
        self.phase = phase
        self.observe('phase', phase)
        with self.db:
            self.update()

    def inputs(self):
        return '\n\n'.join(
            row[0]
            for row in self.db.execute(
                HISTORY + '''SELECT text FROM inputs WHERE run_id IN history
                             OR inherited_by IN history ORDER BY rowid''', (self.id,)
            )
        )

    def add(self, text, redirect, mid, received):
        with self.db:
            self.manager.session_runtime(self.key).write(
                self.task, [(mid, received, text)], 'interrupt' if redirect else 'steer', self.id)
        self.append_committed(text, redirect)

    def append_committed(self, text, redirect):
        self.waiting.append(text)
        if self.team:
            self.team.steer()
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
            goal = revision(self.db, self.id)
            for index, call in enumerate(reply['tool_calls']):
                op = uuid4().hex
                self.db.execute('INSERT INTO operation_evidence(op,goal) VALUES(?,?)', (op, goal))
                ops.append(op)
                fn = call['function']
                self.db.execute(
                    """INSERT INTO operations(id,run_id,batch,call_id,name,args,state,model_text)
                    VALUES (?,?,?,?,?,?,'PENDING',?)""",
                    (
                        op,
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

    def authorization(self):
        row = self.db.execute(
            "SELECT version FROM runs WHERE id=? AND scope=? AND session=? AND archived=0 AND status='RUNNING'",
            (self.id, *self.manager.owner(self.key)),
        ).fetchone()
        if not row:
            raise ValueError('执行归属或状态已改变')
        return self.id, row[0], revision(self.db, self.id)

    def start_tool(self, op, policy, *, name, raw, call_id, authorization=None, decision=None):
        self.check()
        with transaction(self.db, immediate=True):
            self.check()
            current = self.authorization()
            if authorization is not None and current != authorization:
                raise ValueError('目标已变化，旧授权失效')
            if decision == 'APPROVED':
                grant, self.approved = self.approved, None
                if (not grant or grant[0] != op or time.monotonic() >= grant[2]
                        or not self.db.execute(
                            'SELECT 1 FROM tool_decisions WHERE op=? AND code=?', (op, grant[1])
                        ).fetchone()):
                    raise ValueError('审批已过期或已失效')
            if decision and not self.db.execute(
                'SELECT 1 FROM tool_decisions WHERE op=? AND decision=?', (op, decision)
            ).fetchone():
                raise ValueError('操作授权记录无效')
            if not self.db.execute(
                """UPDATE operations SET state='RUNNING'
                WHERE id=? AND run_id=? AND state='PENDING' AND name=? AND args=? AND call_id=?""",
                (op, self.id, name, raw, call_id),
            ).rowcount:
                raise ValueError('操作已领取或计划已变化，未执行')
            self.phase = 'EXECUTING_TOOL'
            self.update()
        if READ_OPERATION.get() == op:
            self.reads.add(op)
        else:
            self.current_op, self.policy = op, policy

    def record(self, op, state, text, ref=None):
        with self.db:
            version = self.file_versions.pop(op, None)
            expected = 'PENDING' if state in ('SKIPPED', 'CANCELLED') else 'RUNNING'
            if not self.db.execute(
                'UPDATE operations SET state=?,result=?,ref=? WHERE id=? AND run_id=? AND state=?',
                (state, text, ref, op, self.id, expected),
            ).rowcount:
                raise ValueError('操作不属于本次执行或已经结束')
            if version and state == 'SUCCEEDED':
                self.db.execute('UPDATE operation_evidence SET path=?,digest=? WHERE op=?', (*version, op))
            self.update()
        self.reads.discard(op)
        self.current_op = self.policy = None
        self.check()

    def interrupt(self, reason):
        if self.requested == 'USER_STOP' or (self.requested and reason != 'USER_STOP'):
            return
        status = 'CANCELLING' if reason == 'USER_STOP' else 'PAUSING'
        with transaction(self.db):
            changed = self.db.execute(
                """UPDATE tasks SET status=?,reason=? WHERE id=?
                   AND status IN ('RUNNING','PAUSING','CANCELLING')
                   AND (SELECT id FROM task_runs WHERE task=tasks.id ORDER BY rowid DESC LIMIT 1)=?""",
                (status, reason, self.task, self.id),
            ).rowcount
        if not changed:
            return
        self.requested = reason
        self.cancel_signal.set()
        if self.team:
            self.team.interrupt.set()
        for child in list(self.children):
            child.cancel()
        if self.current_op is None or self.policy.cancellable:
            if self.worker and self.worker_started and not getattr(self.worker, 'cancelling', lambda: 0)():
                self.worker.cancel()
        if self.timer is None:
            self.timer = asyncio.create_task(self._monitor())

    async def _monitor(self):
        await asyncio.sleep(5)
        if self.requested in ('USER_STOP', 'EMERGENCY_STOP') and self.current_op and self.policy.terminate:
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
            """UPDATE operations SET state='UNKNOWN'
            WHERE run_id=? AND state='RUNNING'""",
            (self.id,),
        )
        self.db.execute(
            """UPDATE operations SET state='CANCELLED'
            WHERE run_id=? AND state='PENDING'""",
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
        reason = 'MISSING_EVIDENCE' if result.stop_reason == 'partial' else self.reason or 'NORMAL'
        self.finish(status, reason, result.text)
        self.manager.stage_reply(self, result)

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
            if self.manager.remote and self.requested not in ('USER_STOP', 'USER_PAUSE', 'EMERGENCY_STOP'):
                try:
                    self.manager.stage_reply(self, '任务未完成，请联系助手所有者检查运行记录。')
                except sqlite3.Error:
                    # A broken outbox must not roll back the interruption itself.
                    logging.exception('无法登记任务中断通知')

    def reusable(self, op):
        from pathlib import Path
        from file_tools import load, digest

        row = self.db.execute(
            HISTORY + """SELECT o.name,coalesce(e.path,i.path),coalesce(e.digest,i.expected)
               FROM operations o JOIN operation_evidence e ON e.op=o.id
               LEFT JOIN operation_intents i ON i.op=o.id
               WHERE o.id=? AND o.run_id IN history AND e.goal=?""",
            (self.id, op, revision(self.db, self.id)),
        ).fetchone()
        if not row:
            return False
        name, path, expected = row
        registry = self.manager.agent.loop.execute
        if hasattr(registry, 'allowed') and not registry.allowed(name):
            return False
        if path is None:
            return name != 'read_file'
        if not registry.allowed('read_file') or 'read_file' in getattr(registry, 'reviewed', ()):
            return False
        try:
            return digest(load(Path(self.manager.sessions.root), path).data) == expected
        except (OSError, ValueError):
            return False

    def snapshot(self):
        # Reconstruct from the journal, without replaying tool plans as commands.
        count = self.db.execute(HISTORY + 'SELECT COUNT(*) FROM operations WHERE run_id IN history', (self.id,)).fetchone()[0]
        if not count:
            return {}
        ops = self.db.execute(
            HISTORY + """SELECT id,name,args,state,result,ref,model_text FROM operations
            WHERE run_id IN history ORDER BY rowid DESC""",
            (self.id,),
        )
        tail, used = [], 0
        for op, name, args, state, result, ref, caption in ops:
            data = dict(operation=op, tool=name, status=state)
            if self.reusable(op):
                data['args'] = args[:600]
            else:
                data['note'] = '目标、权限或资源版本已变化或无法验证，请重新核实。'
                caption = result = None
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
        saved = self.db.execute('SELECT guard FROM runs WHERE id=?', (self.id,)).fetchone()[0]
        if saved:
            guard.restore(json.loads(saved))

    def save_guard(self):
        with self.db:
            self.db.execute('UPDATE runs SET guard=? WHERE id=?', (encode(self.guard.snapshot()), self.id))
            self.update()

    def lookup(self, key, index):
        row = self.db.execute(
            HISTORY + 'SELECT id,result FROM operations WHERE run_id IN history AND ref=?', (self.id, f'{key}:{index}')
        ).fetchone()
        if row:
            return row[1] if self.reusable(row[0]) else None
        return self.manager.sessions.lookup_result(*self.context_key, key, index)
