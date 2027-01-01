"""Session-owned execution records. The v13 bridge is retired by v20."""

from dataclasses import dataclass
import json
import sqlite3


@dataclass(frozen=True)
class RunRecord:
    id: str
    scope: str
    session: str
    mode: str
    status: str
    phase: str | None
    reason: str | None
    started: float
    ended: float | None
    pid: int | None
    resumed_from: str | None
    retry_of: str | None
    parent_run_id: str | None
    limits_json: str | None
    elapsed: float
    iterations: int
    calls: int
    tools: int
    tokens: int
    incomplete: bool
    result_key: str | None
    branch_id: str | None


def get(db, owner, uid):
    """Read by (scope, session) even when the caller already knows the ID."""
    columns = ','.join(RunRecord.__dataclass_fields__)
    row = db.execute(f'SELECT {columns} FROM runs WHERE scope=? AND session=? AND id=?',
                     (*owner, uid)).fetchone()
    if row is None:
        return None
    values = dict(zip(RunRecord.__dataclass_fields__, row, strict=True))
    values['incomplete'] = bool(values['incomplete'])
    return RunRecord(**values)


def start(db, owner, uid, *, mode, limits, pid, started, resumed_from=None, retry_of=None,
          parent_run_id=None, branch_id=None, timeline_id=None):
    """Caller owns the transaction. Links point to existing runs of the same owner."""
    if mode not in ('foreground', 'background'):
        raise ValueError('无效的执行方式')
    if branch_id is not None and parent_run_id is None:
        raise ValueError('委派分支缺少父执行')
    if parent_run_id is not None and (resumed_from or retry_of):
        raise ValueError('子执行不能独立恢复')
    for source, states in ((resumed_from, ('PAUSED', 'INTERRUPTED', 'WAITING_USER')),
                           (retry_of, ('FAILED',)), (parent_run_id, ('RUNNING',))):
        if source is not None:
            previous = get(db, owner, source)
            if previous is None or previous.parent_run_id is not None or previous.status not in states:
                raise ValueError('无效的执行关联')
    if parent_run_id and not db.execute(
        "SELECT 1 FROM runs WHERE id=? AND archived=0 AND mode=?", (parent_run_id, mode)
    ).fetchone():
        raise ValueError('父执行已归档或模式不匹配')
    origin = parent_run_id or resumed_from or retry_of
    if origin:
        timeline_id, = db.execute('SELECT timeline_id FROM runs WHERE id=?', (origin,)).fetchone()
    db.execute("""INSERT INTO runs(id,scope,session,mode,status,phase,started,pid,
                  limits_json,resumed_from,retry_of,parent_run_id,branch_id,timeline_id)
                  VALUES(?,?,?,?,'RUNNING','PREPARING',?,?,?,?,?,?,?,?)""",
               (uid, *owner, mode, started, pid, json.dumps(limits), resumed_from,
                retry_of, parent_run_id, branch_id, timeline_id or uid))


def install(db):
    db.execute("""CREATE TABLE runs(
        id TEXT PRIMARY KEY NOT NULL, scope TEXT NOT NULL, session TEXT NOT NULL,
        mode TEXT NOT NULL CHECK(mode IN ('foreground','background','unknown')),
        status TEXT NOT NULL CHECK(status IN ('RUNNING','PAUSING','CANCELLING',
            'PAUSED','INTERRUPTED','CANCELLED','COMPLETED','FAILED','WAITING_USER','UNKNOWN')),
        phase TEXT, reason TEXT, started REAL NOT NULL, ended REAL, pid INTEGER,
        resumed_from TEXT, retry_of TEXT, parent_run_id TEXT, limits_json TEXT,
        elapsed REAL NOT NULL DEFAULT 0, iterations INTEGER NOT NULL DEFAULT 0,
        calls INTEGER NOT NULL DEFAULT 0, tools INTEGER NOT NULL DEFAULT 0,
        tokens INTEGER NOT NULL DEFAULT 0, incomplete INTEGER NOT NULL DEFAULT 0,
        result_key TEXT, CHECK(resumed_from IS NULL OR retry_of IS NULL))""")
    db.execute('CREATE INDEX runs_session ON runs(scope,session,started,id)')
    db.execute('CREATE UNIQUE INDEX runs_resume ON runs(resumed_from) WHERE resumed_from IS NOT NULL')
    db.execute("""CREATE UNIQUE INDEX runs_foreground ON runs(scope,session)
        WHERE mode='foreground' AND parent_run_id IS NULL
        AND status IN ('RUNNING','PAUSING','CANCELLING')""")
    _import_v13(db)
    _bridge_v13(db)


def _import_v13(db):
    # A missing owner must abort the upgrade rather than discard or expose an execution.
    if db.execute('SELECT 1 FROM task_runs r LEFT JOIN tasks t ON t.id=r.task WHERE t.id IS NULL LIMIT 1').fetchone():
        raise sqlite3.IntegrityError('执行记录缺少所属会话')
    # Only the latest attempt can inherit live fields. The old schema did not record
    # per-attempt end times, predecessor links or historical limits.
    db.execute("""WITH attempts AS (
        SELECT r.*, row_number() OVER (PARTITION BY task ORDER BY rowid DESC) AS pos
        FROM task_runs r)
        INSERT INTO runs(id,scope,session,mode,status,phase,reason,started,pid,
                         elapsed,iterations,calls,tools,tokens,incomplete,result_key)
        SELECT r.id,t.scope,t.session,
            CASE WHEN t.kind IN ('foreground','background') THEN t.kind ELSE 'unknown' END,
            CASE WHEN r.reason='USER_PAUSE' THEN 'PAUSED'
                 WHEN r.reason='USER_STOP' THEN 'CANCELLED'
                 WHEN q.delivery IS NOT NULL THEN 'WAITING_USER'
                 WHEN r.pos=1 AND t.status IN ('RUNNING','PAUSING','CANCELLING') AND r.reason IS NULL
                     THEN t.status
                 WHEN r.pos=1 AND t.status IN ('PAUSED','INTERRUPTED','COMPLETED','FAILED','CANCELLED')
                      AND t.reason=r.reason THEN t.status
                 ELSE 'UNKNOWN' END,
            CASE WHEN r.pos=1 THEN t.phase END,
            CASE WHEN q.delivery IS NOT NULL THEN 'WAITING_USER'
                 WHEN r.pos=1 AND t.status IN ('PAUSING','CANCELLING') THEN t.reason
                 ELSE r.reason END,
            r.started,CASE WHEN r.pos=1 AND t.status IN ('RUNNING','PAUSING','CANCELLING') THEN t.pid END,
            r.elapsed,r.iterations,r.calls,r.tools,r.tokens,r.incomplete,r.result_key
        FROM attempts r JOIN tasks t ON t.id=r.task LEFT JOIN task_questions q ON q.delivery=r.id""")


def _bridge_v13(db):
    # Old writers still own scheduling in P1. Preserve their transaction boundaries,
    # including late provider billing updates and crash recovery. Never reopen a run.
    db.execute("""CREATE TRIGGER sync_run_metrics AFTER UPDATE ON task_runs BEGIN
        UPDATE runs SET elapsed=NEW.elapsed, iterations=NEW.iterations, calls=NEW.calls,
            tools=NEW.tools, tokens=NEW.tokens, incomplete=NEW.incomplete, result_key=NEW.result_key
        WHERE id=NEW.id;
        END""")
    db.execute("""CREATE TRIGGER sync_run_state AFTER UPDATE OF phase,status ON tasks
        WHEN OLD.status IN ('RUNNING','PAUSING','CANCELLING') BEGIN
        UPDATE runs SET status=NEW.status, phase=NEW.phase, pid=NEW.pid,
            reason=CASE WHEN NEW.status='WAITING_USER' THEN 'WAITING_USER' ELSE NEW.reason END,
            ended=CASE WHEN NEW.status NOT IN ('RUNNING','PAUSING','CANCELLING')
                       THEN (julianday('now')-2440587.5)*86400 END
        WHERE id=(SELECT id FROM task_runs WHERE task=NEW.id ORDER BY rowid DESC LIMIT 1)
          AND status IN ('RUNNING','PAUSING','CANCELLING');
        END""")


def install_parallel(db):
    """v18. A branch follows the current attempt. Each child retains its original parent."""
    db.execute('ALTER TABLE runs ADD COLUMN branch_id TEXT')
    db.execute('CREATE INDEX runs_children ON runs(parent_run_id,branch_id) WHERE parent_run_id IS NOT NULL')
    db.execute("""CREATE TABLE background_runs(
        run_id TEXT PRIMARY KEY REFERENCES runs(id), context_id TEXT NOT NULL, answer TEXT)""")
    # v17 retained only the latest background answer, and keyed private history by batch.
    db.execute("""INSERT INTO background_runs
        SELECT r.id,a.task,CASE WHEN a.rowid=(SELECT max(rowid) FROM task_runs WHERE task=a.task)
          THEN t.answer END FROM runs r JOIN task_runs a ON a.id=r.id JOIN tasks t ON t.id=a.task
        WHERE r.mode='background' AND r.parent_run_id IS NULL""")
    db.execute('DROP TRIGGER cancel_delegations')
    db.execute("""UPDATE delegations SET parent=(SELECT id FROM task_runs
        WHERE task=delegations.parent ORDER BY rowid DESC LIMIT 1)""")
    db.execute("""CREATE TRIGGER inherit_branches AFTER INSERT ON runs
        WHEN NEW.resumed_from IS NOT NULL OR NEW.retry_of IS NOT NULL BEGIN
        UPDATE delegations SET parent=NEW.id WHERE parent=coalesce(NEW.resumed_from,NEW.retry_of);
        END""")
    db.execute("""CREATE TRIGGER abandon_branches AFTER UPDATE OF revoked ON run_checkpoints
        WHEN NEW.revoked=1 BEGIN
        UPDATE delegations SET state='CANCELLED' WHERE parent=NEW.run_id AND state IN ('RUNNING','PENDING');
        END""")
    db.execute("""CREATE TRIGGER close_branches AFTER UPDATE OF status ON runs
        WHEN NEW.parent_run_id IS NULL AND NEW.status IN
        ('COMPLETED','CANCELLED','INTERRUPTED','FAILED','PAUSED','WAITING_USER') BEGIN
        UPDATE delegations SET state=CASE WHEN NEW.status IN ('COMPLETED','CANCELLED')
            THEN 'CANCELLED' ELSE 'PENDING' END
            WHERE parent=NEW.id AND state IN ('PENDING','RUNNING');
        UPDATE runs SET status=CASE WHEN NEW.status IN ('COMPLETED','CANCELLED')
            THEN 'CANCELLED' ELSE 'INTERRUPTED' END,ended=NEW.ended,pid=NULL,
            incomplete=1,reason='PARENT_ENDED'
            WHERE parent_run_id=NEW.id AND status='RUNNING';
        END""")
    # A child can only be re-dispatched by its parent, never directly resumed.
    from recovery import install_checkpoint_trigger
    db.execute('DROP TRIGGER save_run_checkpoint')
    install_checkpoint_trigger(db)
    db.execute("""UPDATE run_checkpoints SET revoked=1 WHERE run_id IN
        (SELECT id FROM runs WHERE parent_run_id IS NOT NULL)""")


def background(db, owner, uid):
    row = db.execute("""SELECT CASE WHEN c.revoked=1 THEN 'CANCELLED' ELSE r.status END,r.answer
        FROM background_runs b JOIN runs r ON r.id=b.run_id LEFT JOIN run_checkpoints c ON c.run_id=r.id
        WHERE r.scope=? AND r.session=? AND r.id=? AND r.archived=0""", (*owner, uid)).fetchone()
    if row is None:
        raise ValueError('本会话没有该后台执行')
    return row


def root_timeline(db, owner, uid):
    """Resolve a visible root Run in exactly one session."""
    row = db.execute("""SELECT timeline_id FROM runs WHERE id=? AND scope=? AND session=?
        AND parent_run_id IS NULL AND archived=0""", (uid, *owner)).fetchone()
    if not row:
        raise ValueError('请指定当前会话未归档的主执行 ID')
    return row[0]


@dataclass(frozen=True)
class Attempt:
    sequence: int
    id: str
    session: str
    mode: str
    status: str
    latest: bool


def timeline_history(db, scope, timeline):
    """Return root attempts in execution order, excluding archived runs and content."""
    rows = db.execute("""SELECT r.execution_seq,r.id,r.session,r.mode,coalesce(s.status,r.status),
        h.run_id IS NOT NULL
        FROM runs r LEFT JOIN run_heads_view h ON h.run_id=r.id
        LEFT JOIN session_items s ON s.id=h.id
        WHERE r.timeline_id=? AND r.scope=? AND r.archived=0 AND r.parent_run_id IS NULL
        ORDER BY r.execution_seq""", (timeline, scope))
    return [Attempt(*row[:-1], bool(row[-1])) for row in rows]
