"""Transport-independent application boundary for a trusted local client.

Use on the RunManager's event loop. A workspace is bound at construction,
and every task operation targets an explicit session, never a window's selection.
"""
import asyncio
from dataclasses import dataclass
import time

import run_store
from agent import LOCAL_USER
from diagnostics import KINDS, PURPOSES, STATES, TOOLS
from storage import transaction
from session_runtime import Submission


@dataclass(frozen=True)
class TaskState:
    task_id: str
    kind: str
    status: str
    phase: str | None
    reason: str | None
    held: bool
    run_id: str | None
    owned_here: bool
    tokens: int
    incomplete: bool
    unknown_operations: int


@dataclass(frozen=True)
class PendingApproval:
    task_id: str
    run_id: str
    code: str
    preview: str
    remaining_seconds: float


@dataclass(frozen=True)
class RunState:
    run_id: str
    mode: str
    status: str
    phase: str | None
    reason: str | None
    parent_run_id: str | None
    branch_id: str | None
    resumed_from: str | None
    retry_of: str | None
    calls: int
    tokens: int
    incomplete: bool
    owned_here: bool


@dataclass(frozen=True)
class Snapshot:
    session: str
    cursor: int
    tasks: tuple[TaskState, ...]
    approval: PendingApproval | None
    pending_deliveries: tuple[str, ...] = ()
    foreground: RunState | None = None
    runs: tuple[RunState, ...] = ()
    pending_inputs: tuple[str, ...] = ()


@dataclass(frozen=True)
class PublicEvent:
    seq: int
    task_id: str
    kind: str
    state: str
    component: str | None
    run_id: str | None
    operation_id: str | None
    branch_id: str | None
    delivery_id: str | None
    amount: int | None


class SnapshotRequired(ValueError):
    """The requested cursor is outside the retained event log."""


class LocalService:
    def __init__(self, manager, *, online):
        if manager.remote:
            raise PermissionError('外部渠道不能绑定本地应用服务')
        self._manager = manager
        self._sessions = manager.sessions
        self._online = online

    def recover(self):
        from runtime import recover
        recover(self._manager.db, self._sessions.scope(LOCAL_USER))

    def acknowledge(self, session, delivery_id):
        key = self._key(session)
        return bool(self._manager.outbox.local(self._manager.owner(key), delivery_id, lambda _: True))

    def current_session(self):
        return self._sessions.resolve(LOCAL_USER)

    def list_sessions(self):
        return self._sessions.list_sessions(LOCAL_USER)

    def create_session(self, name=None):
        return self._sessions.create(LOCAL_USER, name)

    def switch_session(self, name):
        return self._sessions.switch(LOCAL_USER, name)

    def _key(self, session):
        if not isinstance(session, str) or not session:
            raise ValueError('请指定会话')
        return self._manager.key(LOCAL_USER, session)

    def history(self, session, *, limit=50):
        # Only committed questions and answers. No model exchanges or tool bodies.
        return list(self._sessions.history(*self._key(session), limit=limit))

    def _require_online(self):
        if not self._online:
            raise ValueError('执行任务需要 --online。')

    def submit(self, session, text, *, mode='interrupt', request_id=None) -> Submission:
        self._require_online()
        return self._manager.submit_local(self._key(session), text, mode, request_id)

    def submit_input(self, session, text, request_id, mode='interrupt'):
        admission = self.submit(session, text, mode=mode, request_id=request_id)
        uid, run = self.input_binding(session, request_id)
        return dict(input_id=uid, action=admission.action, run_id=run)

    def input_binding(self, session, request_id):
        owner = self._manager.owner(self._key(session))
        return self._manager.db.execute("""SELECT i.id,i.run_id FROM local_submissions s
            JOIN inputs i ON i.id=s.input_id WHERE s.scope=? AND s.session=? AND s.request_id=?""",
            (*owner, request_id)).fetchone()

    def withdraw_batch(self, session, task_id):
        runtime = self._manager.session_runtime(self._key(session))
        with transaction(self._manager.db, immediate=True):
            if not runtime.withdraw(task_id):
                raise SnapshotRequired('输入已被领取或撤回')

    def withdraw_input(self, session, input_id):
        key = self._key(session)
        db = self._manager.db
        with transaction(db, immediate=True):
            row = db.execute("""SELECT batch_id FROM inputs WHERE id=? AND scope=? AND session=?
                                AND run_id IS NULL""", (input_id, *self._manager.owner(key))).fetchone()
            if not row or not self._manager.session_runtime(key).withdraw(row[0]):
                raise ValueError('输入已被领取或撤回')
        return True

    def _runs(self, key, uid=None, *, foreground=False):
        manager = self._manager
        sql = """SELECT r.id,r.mode,coalesce(h.status,r.status),
            r.phase,coalesce(h.reason,r.reason),r.parent_run_id,r.branch_id,r.resumed_from,r.retry_of,
            r.calls,r.tokens,r.incomplete
            FROM runs r LEFT JOIN run_heads_view h ON h.run_id=r.id
            WHERE r.scope=? AND r.session=? AND r.archived=0"""
        args = manager.owner(key)
        if uid is not None:
            sql += ' AND r.id=?'
            args += (uid,)
        if foreground:
            sql += " AND r.mode='foreground' AND r.parent_run_id IS NULL"
        sql += """ ORDER BY r.status IN ('RUNNING','PAUSING','CANCELLING') DESC,
                   r.execution_seq DESC LIMIT ?"""
        for row in manager.db.execute(sql, (*args, 1 if foreground else 100)):
            worker = manager.jobs.get(row[0]) if row[1] == 'background' else manager.active.get(key)
            owned = worker is not None and worker.id == (row[5] or row[0])
            safe = [v if v in STATES else None for v in row[3:5]]
            yield RunState(*row[:3], *safe, *row[5:-1], bool(row[-1]), owned)

    def run(self, session, run_id):
        record = next(self._runs(self._key(session), run_id), None)
        if record is None:
            raise ValueError('本会话没有该执行')
        return record

    def pause(self, session, task_id):
        self._manager.interrupt_task(self._key(session), task_id, pause=True)
        return self.task(session, task_id)

    def cancel(self, session, task_id):
        self._manager.interrupt_task(self._key(session), task_id, pause=False)
        return self.task(session, task_id)

    def resume(self, session, task_id, *, extra=None):
        self._require_online()
        if not task_id:
            raise ValueError('请指定任务 ID')
        self._manager.resume_task(self._key(session), task_id, extra)
        return self.task(session, task_id)

    def start_background(self, session, text):
        self._require_online()
        return self._manager.start_background(self._key(session), text)

    def background_result(self, session, run_id):
        owner = self._manager.owner(self._key(session))
        return run_store.background(self._manager.db, owner, run_id)

    def pause_run(self, session, run_id):
        self._manager.stop_run(self._key(session), run_id, pause=True)

    def cancel_run(self, session, run_id):
        self._manager.stop_run(self._key(session), run_id, pause=False)

    def resume_run(self, session, run_id, *, extra=None):
        self._require_online()
        return self._manager.continue_run(self._key(session), run_id, extra=extra)

    def retry_run(self, session, run_id, *, extra=None):
        self._require_online()
        return self._manager.continue_run(self._key(session), run_id, retry=True, extra=extra)

    def _states(self, key, task_id=None):
        manager = self._manager
        rows = manager.db.execute("""
            SELECT t.id,t.kind,t.status,t.phase,t.reason,t.held,
                (SELECT id FROM runs WHERE timeline_id=t.id AND parent_run_id IS NULL ORDER BY execution_seq DESC LIMIT 1),
                coalesce(sum(r.tokens),0),coalesce(max(r.incomplete),0),
                (SELECT count(*) FROM operations o JOIN runs a ON a.id=o.run_id WHERE a.timeline_id=t.id AND state='UNKNOWN')
            FROM session_items t LEFT JOIN runs r ON r.timeline_id=t.id AND r.parent_run_id IS NULL
            WHERE t.scope=? AND t.session=? AND (r.id IS NULL OR r.id!=t.id) AND t.kind IN ('foreground','background')
                AND (? IS NULL OR t.id=?)
            GROUP BY t.id ORDER BY t.updated DESC,t.id
        """, (*manager.owner(key), task_id, task_id))
        for task, kind, status, phase, reason, held, run_id, tokens, incomplete, unknown in rows:
            run = manager.jobs.get(run_id) if kind == 'background' else manager.active.get(key)
            owned = run is not None and run.id == run_id and run.timeline_id == task
            # WAITING_USER stores a question code in reason. Never serialize it here.
            yield TaskState(task, kind, status, phase, reason if reason in STATES else None,
                            bool(held), run_id, owned,
                            tokens, bool(incomplete), unknown)

    def task(self, session, task_id):
        if not task_id:
            raise ValueError('请指定任务 ID')
        state = next(self._states(self._key(session), task_id), None)
        if state is None:
            raise ValueError('本会话没有该任务')
        return state

    def pending_approval(self, session):
        run = self._manager.active.get(self._key(session))
        review = run.review if run and not run.requested else None
        if review and not review.response.done():
            remaining = review.deadline - time.monotonic()
            if remaining > 0:
                return PendingApproval(run.timeline_id, run.id, review.code, review.preview, remaining)
        return None

    def decide(self, session, run_id, code, allow):
        run = self._manager.active.get(self._key(session))
        if not run or run.id != run_id:
            raise ValueError('审批对应的执行已失效')
        self.resolve_approval(session, run.timeline_id, run_id, code, allow=allow)

    def resolve_approval(self, session, task_id, run_id, code, *, allow):
        run = self._manager.active.get(self._key(session))
        if (type(allow) is not bool or not run or run.requested or not run.review
                or run.timeline_id != task_id or run.id != run_id):
            raise ValueError('无效的审批请求')
        run.review.resolve(code, 'APPROVED' if allow else 'REJECTED')

    def _cursor(self):
        # sqlite_sequence survives pruning even when no events remain.
        row = self._manager.db.execute("SELECT seq FROM sqlite_sequence WHERE name='run_events'").fetchone()
        return row[0] if row else 0

    def snapshot(self, session):
        key = self._key(session)
        with transaction(self._manager.db):
            pending = self._manager.outbox.outstanding(self._manager.owner(key))
            inputs = self._manager.db.execute("""SELECT i.id FROM inputs i
                JOIN input_queue q ON q.id=i.batch_id WHERE q.scope=? AND q.session=?
                AND q.status='PENDING' ORDER BY i.rowid""", self._manager.owner(key))
            return Snapshot(session, self._cursor(), tuple(self._states(key)),
                            self.pending_approval(session), tuple(row[0] for row in pending),
                            next(self._runs(key, foreground=True), None), tuple(self._runs(key)),
                            tuple(row[0] for row in inputs))

    def events_after(self, session, cursor):
        """Read one bounded page. Return its next cursor even if all events were filtered."""
        key = self._key(session)
        db = self._manager.db
        with transaction(db):
            high = self._cursor()
            first = db.execute('SELECT min(seq) FROM run_events').fetchone()[0]
            floor = first - 1 if first is not None else high
            if type(cursor) is not int or not floor <= cursor <= high:
                raise SnapshotRequired('事件游标失效，请重新获取快照')
            rows = db.execute("""
                SELECT e.seq,e.root,e.kind,e.state,e.component,e.run_id,e.op_id,
                       e.branch_id,e.delivery_id,e.amount
                FROM run_events e LEFT JOIN runs r ON r.id=e.run_id
                LEFT JOIN session_items t ON e.run_id IS NULL AND t.id=e.root
                WHERE e.seq>? AND (
                    (r.scope=? AND r.session=? AND r.archived=0 AND r.timeline_id=e.root)
                    OR (e.run_id IS NULL AND t.scope=? AND t.session=? AND t.kind IN ('foreground','background')))
                ORDER BY e.seq LIMIT 256
            """, (cursor, *self._manager.owner(key), *self._manager.owner(key)))
            page = rows.fetchall()
            events = []
            for seq, task, kind, state, component, run, op, branch, delivery, amount in page:
                if kind not in KINDS:
                    continue
                if component and component not in TOOLS | PURPOSES:
                    component = 'external'
                events.append(PublicEvent(seq, task, kind, state if state in STATES else 'UNKNOWN',
                                          component, run, op, branch, delivery,
                                          amount if type(amount) is int else None))
            return (page[-1][0] if len(page) == 256 else high), tuple(events)

    async def watch(self, session, cursor):
        """Local writes wake subscribers. Periodic catch-up covers other connections."""
        while not self._manager.closing:
            changed = self._sessions.event_signal()
            cursor, events = self.events_after(session, cursor)
            if events:
                for event in events:
                    yield event
                continue
            try:
                await asyncio.wait_for(changed.wait(), 2)
            except asyncio.TimeoutError:
                pass
