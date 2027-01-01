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
    run_id: str
    code: str
    preview: str
    remaining_seconds: float


@dataclass(frozen=True)
class LegacyApproval(PendingApproval):
    task_id: str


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
    approval: PendingApproval | None
    pending_deliveries: tuple[str, ...] = ()
    foreground: RunState | None = None
    runs: tuple[RunState, ...] = ()
    pending_inputs: tuple[str, ...] = ()
    next_offset: int | None = None


@dataclass(frozen=True)
class LegacySnapshot(Snapshot):
    tasks: tuple[TaskState, ...] = ()


@dataclass(frozen=True)
class PublicEvent:
    seq: int
    timeline_id: str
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
        from recovery import recover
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

    def submit_input(self, session, text, request_id, mode='interrupt', *, expected_run_id=None):
        self._require_online()
        if mode == 'steer' and not expected_run_id:
            raise ValueError('定向追加需要指定 expected_run_id')
        admission = self._manager.submit_local(self._key(session), text, mode, request_id,
                                               expected_run_id=expected_run_id)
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
            runtime.check_owner()
            if not task_id or not runtime.withdraw(task_id):
                raise SnapshotRequired('输入已被领取或撤回')

    def withdraw_input(self, session, input_id, *, whole_batch=False):
        runtime = self._manager.session_runtime(self._key(session))
        with transaction(runtime.db, immediate=True):
            runtime.check_owner()
            row = runtime.db.execute("""SELECT i.batch_id, EXISTS(
                    SELECT 1 FROM inputs other WHERE other.batch_id=i.batch_id AND other.id!=i.id
                    AND other.run_id IS NULL AND other.mode IS NOT NULL)
                FROM inputs i JOIN input_queue q ON q.id=i.batch_id
                WHERE i.id=? AND i.scope=? AND i.session=? AND i.run_id IS NULL
                AND i.mode IS NOT NULL AND q.status='PENDING'""",
                (input_id, *runtime.owner)).fetchone()
            if row and row[1] and whole_batch is not True:
                raise ValueError('合并输入只能整批撤回')
            if not row or not runtime.withdraw(row[0]):
                raise ValueError('输入已被领取或撤回')
        return True

    def _runs(self, key, uid=None, *, foreground=False, limit=100, offset=0):
        manager = self._manager
        # Page first. Otherwise SQLite materializes every historical head for both lookups.
        sql = """WITH page AS (
            SELECT id,mode,status,phase,reason,parent_run_id,branch_id,resumed_from,retry_of,
                   calls,tokens,incomplete,execution_seq,status IN ('RUNNING','PAUSING','CANCELLING') AS live
            FROM runs r WHERE r.scope=? AND r.session=? AND r.archived=0"""
        args = manager.owner(key)
        if uid is not None:
            sql += ' AND r.id=?'
            args += (uid,)
        if foreground:
            sql += " AND r.mode='foreground' AND r.parent_run_id IS NULL"
        sql += """ ORDER BY live DESC,execution_seq DESC LIMIT ? OFFSET ?),
            heads AS MATERIALIZED (
                SELECT run_id,status,reason FROM run_heads_view WHERE run_id IN (SELECT id FROM page)
            )
            SELECT r.id,r.mode,coalesce(h.status,r.status),r.phase,
                   CASE WHEN h.run_id IS NULL THEN r.reason ELSE h.reason END,
                   r.parent_run_id,r.branch_id,r.resumed_from,r.retry_of,r.calls,r.tokens,r.incomplete
            FROM page r LEFT JOIN heads h ON h.run_id=r.id ORDER BY r.live DESC,r.execution_seq DESC"""
        for row in manager.db.execute(sql, (*args, 1 if foreground else limit, offset)):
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

    def pending_approval(self, session, *, legacy=False):
        run = self._manager.active.get(self._key(session))
        review = run.review if run and not run.requested else None
        if review and not review.response.done():
            remaining = review.deadline - time.monotonic()
            if remaining > 0:
                args = (run.id, review.code, review.preview, remaining)
                return LegacyApproval(*args, run.timeline_id) if legacy else PendingApproval(*args)
        return None

    def decide(self, session, run_id, code, allow):
        run = self._manager.active.get(self._key(session))
        if type(allow) is not bool or not run or run.id != run_id or run.requested or not run.review:
            raise ValueError('无效的审批请求')
        run.review.resolve(code, 'APPROVED' if allow else 'REJECTED')

    def resolve_approval(self, session, task_id, run_id, code, *, allow):
        run = self._manager.active.get(self._key(session))
        if not run or run.timeline_id != task_id:
            raise ValueError('无效的审批请求')
        self.decide(session, run_id, code, allow)

    def event_cursor(self):
        # sqlite_sequence survives pruning even when no events remain.
        row = self._manager.db.execute("SELECT seq FROM sqlite_sequence WHERE name='run_events'").fetchone()
        return row[0] if row else 0

    def legacy_event_boundary(self):
        return self._manager.db.execute('SELECT seq FROM v1_event_boundary').fetchone()[0]

    def snapshot(self, session, *, offset=0, legacy=False):
        key = self._key(session)
        owner = self._manager.owner(key)
        size = 100
        limit = -1 if legacy else size + 1
        with transaction(self._manager.db):
            pending = self._manager.outbox.outstanding(owner, limit=limit, offset=offset, newest=not legacy)
            inputs = self._manager.db.execute("""SELECT i.id FROM inputs i
                JOIN input_queue q ON q.id=i.batch_id WHERE q.scope=? AND q.session=?
                AND q.status='PENDING' AND i.run_id IS NULL AND i.mode IS NOT NULL
                ORDER BY i.rowid LIMIT ? OFFSET ?""", (*owner, limit, offset)).fetchall()
            runs = tuple(self._runs(key, limit=size if legacy else limit, offset=offset))
            foreground = next(self._runs(key, foreground=True), None)
            common = (session, self.event_cursor(), self.pending_approval(session, legacy=legacy))
            if legacy:
                return LegacySnapshot(*common, tuple(row[0] for row in pending), foreground, runs,
                                      tuple(row[0] for row in inputs), tasks=tuple(self._states(key)))
            more = max(len(inputs), len(pending), len(runs)) > size
            return Snapshot(*common, tuple(row[0] for row in pending[:size]), foreground, runs[:size],
                            tuple(row[0] for row in inputs[:size]), offset + size if more else None)

    def events_after(self, session, cursor, *, legacy=False):
        """Read one bounded page. Return its next cursor even if all events were filtered."""
        key = self._key(session)
        db = self._manager.db
        with transaction(db):
            high = self.event_cursor()
            first = db.execute('SELECT min(seq) FROM run_events').fetchone()[0]
            floor = first - 1 if first is not None else high
            if type(cursor) is not int or not floor <= cursor <= high:
                raise SnapshotRequired('事件游标失效，请重新获取快照')
            rows = db.execute("""
                SELECT e.seq,e.root,e.kind,e.state,e.component,e.run_id,e.op_id,
                       e.branch_id,e.delivery_id,e.amount
                FROM run_events e LEFT JOIN runs r ON r.id=e.run_id
                WHERE e.seq>? AND (
                    (r.scope=? AND r.session=? AND r.archived=0 AND r.timeline_id=e.root)
                    OR (e.run_id IS NULL AND EXISTS (
                        SELECT 1 FROM session_items t WHERE t.id=e.root AND t.scope=? AND t.session=?
                        AND t.kind IN ('foreground','background'))))
                ORDER BY e.seq LIMIT 256
            """, (cursor, *self._manager.owner(key), *self._manager.owner(key)))
            page = rows.fetchall()
            events = []
            for seq, task, kind, state, component, run, op, branch, delivery, amount in page:
                if kind == 'task' and not legacy:
                    if run is not None:
                        continue  # pre-upgrade mirror
                    kind = 'input'
                if kind not in KINDS:
                    continue
                if component and component not in TOOLS | PURPOSES:
                    component = 'external'
                events.append(PublicEvent(seq, task, kind, state if state in STATES else 'UNKNOWN',
                                          component, run, op, branch, delivery,
                                          amount if type(amount) is int else None))
            return (page[-1][0] if len(page) == 256 else high), tuple(events)

    async def watch(self, session, cursor, *, legacy=False):
        """Local writes wake subscribers. Periodic catch-up covers other connections."""
        while not self._manager.closing:
            changed = self._sessions.event_signal()
            cursor, events = self.events_after(session, cursor, legacy=legacy)
            if events or cursor < self.event_cursor():
                for event in events:
                    yield event
                continue
            try:
                await asyncio.wait_for(changed.wait(), 2)
            except asyncio.TimeoutError:
                pass
