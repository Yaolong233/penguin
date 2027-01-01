"""Per-session input admission and foreground scheduling."""

from dataclasses import dataclass
import time
from uuid import uuid4

import governance
from storage import transaction


class SubmissionConflict(ValueError):
    """A local request ID is already bound to a different or reset input."""


@dataclass(frozen=True)
class Submission:
    task_id: str  # v1 wire name for the stable input batch handle
    action: str

    def describe(self):
        labels = {'started': '开始任务 ', 'queued': '已排队 ', 'steered': '已补充到任务 '}
        return labels[self.action] + self.task_id


def install(db):
    # Preserve rowid order: tool context and reply routing depend on it.
    db.execute('ALTER TABLE task_inputs RENAME TO inputs')
    db.execute('ALTER TABLE inputs RENAME COLUMN task TO batch_id')
    for column in ('scope', 'session', 'run_id', 'mode'):
        db.execute(f'ALTER TABLE inputs ADD COLUMN {column} TEXT')
    db.execute("""UPDATE inputs SET (scope,session)=(
        SELECT scope,session FROM tasks WHERE id=inputs.batch_id)""")
    # Older inputs may span several attempts. Do not invent their receiving run.
    db.execute('CREATE INDEX inputs_run ON inputs(run_id)')
    db.execute("""CREATE VIEW task_inputs AS SELECT rowid AS rowid,id,batch_id AS task,
                  received,text FROM inputs""")
    db.execute("""CREATE TABLE input_queue(
        id TEXT PRIMARY KEY NOT NULL, scope TEXT NOT NULL, session TEXT NOT NULL,
        status TEXT NOT NULL CHECK(status IN ('BUFFERED','PENDING','CANCELLED','ARCHIVED')),
        held INTEGER NOT NULL DEFAULT 0, updated REAL NOT NULL, mode TEXT NOT NULL)""")
    db.execute('CREATE INDEX queue_session ON input_queue(scope,session,status)')
    db.execute("""CREATE UNIQUE INDEX queue_buffer ON input_queue(scope,session)
                  WHERE status='BUFFERED'""")
    # Keep v14 pending rows as execution adapters; preserve the original FIFO order.
    db.execute("""INSERT INTO input_queue SELECT id,scope,session,status,held,updated,'auto'
                  FROM tasks WHERE kind='foreground' AND status IN ('BUFFERED','PENDING') ORDER BY rowid""")
    db.execute("""UPDATE inputs SET mode='auto' WHERE batch_id IN (
        SELECT id FROM input_queue q WHERE NOT EXISTS (
            SELECT 1 FROM task_runs r WHERE r.task=q.id))""")
    # Read-only projection for v1 clients and pre-upgrade pending/clarification rows.
    db.execute("""CREATE VIEW session_items AS
        SELECT id,scope,session,kind,status,phase,reason,held,updated,retries FROM tasks
        WHERE NOT EXISTS (SELECT 1 FROM input_queue q WHERE q.id=tasks.id)
        UNION ALL
        SELECT id,scope,session,'foreground',status,NULL,
               CASE WHEN status='CANCELLED' THEN 'USER_STOP' END,held,updated,0
        FROM input_queue WHERE status!='ARCHIVED'""")


class SessionRuntime:
    def __init__(self, manager, key):
        self.manager = manager
        self.key = key
        self.owner = manager.owner(key)
        self.db = manager.db

    @property
    def active(self):
        return self.manager.active.get(self.key)

    def peer_running(self):
        row = self.db.execute("""SELECT id FROM runs WHERE scope=? AND session=?
            AND mode='foreground' AND parent_run_id IS NULL
            AND status IN ('RUNNING','PAUSING','CANCELLING')""", self.owner).fetchone()
        return bool(row and (not self.active or self.active.id != row[0]))

    def check_owner(self):
        if self.peer_running():
            raise ValueError('本会话正由其他终端执行，请在原终端操作或切换会话。')

    def pending(self):
        return self.db.execute("""SELECT id,status,NULL,NULL,held,updated,0 FROM input_queue
            WHERE scope=? AND session=? AND kind='foreground' AND status='PENDING' ORDER BY rowid""",
            self.owner).fetchall()

    def hold(self, value, *, startup=False):
        with transaction(self.db, immediate=True):
            if startup and self.peer_running():
                return False
            self.check_owner()
            if startup:
                # A local process may have died during the debounce window.
                self.db.execute("""UPDATE input_queue SET status='PENDING'
                    WHERE scope=? AND session=? AND status='BUFFERED'""", self.owner)
            values = (int(value), *self.owner)
            self.db.execute("""UPDATE input_queue SET held=? WHERE scope=? AND session=?
                               AND kind='foreground' AND status='PENDING'""", values)
            return True

    def withdraw(self, batch=None):
        """Cancel only inputs that have not yet been claimed, in the caller's transaction."""
        return self.db.execute("""UPDATE input_queue SET status='CANCELLED'
            WHERE scope=? AND session=? AND status='PENDING' AND (id=? OR ? IS NULL)""",
            (*self.owner, batch, batch)).rowcount

    def write(self, batch, parts, mode, run_id=None):
        self.db.executemany("""INSERT INTO inputs(id,batch_id,received,text,scope,session,mode,run_id)
            VALUES(?,?,?,?,?,?,?,?)""", [(mid, batch, at, text, *self.owner, mode, run_id)
                                         for mid, at, text in parts])

    def enqueue(self, parts, held=False, *, mode='queue', buffered=False):
        batch = uuid4().hex
        self.db.execute("""INSERT INTO input_queue(id,scope,session,status,held,updated,mode)
            VALUES(?,?,?,?,?,?,?)""", (batch, *self.owner, 'BUFFERED' if buffered else 'PENDING',
                                       int(held), time.time(), mode))
        self.write(batch, parts, mode)
        return batch

    def buffer(self, part, channel, mode):
        row = self.buffered()
        if row:
            batch = row[0]
            self.write(batch, [part], mode or channel.mode)
        else:
            batch = self.enqueue([part], mode=mode or channel.mode, buffered=True)
        due = part[1]
        if mode is None and channel.quiet:
            first = self.db.execute('SELECT min(received) FROM inputs WHERE batch_id=?', (batch,)).fetchone()[0]
            due = min(first + channel.maximum, due + channel.quiet)
        self.db.execute('UPDATE input_queue SET updated=? WHERE id=?', (due, batch))
        return due

    def buffered(self):
        return self.db.execute("""SELECT id,updated,mode FROM input_queue
            WHERE scope=? AND session=? AND status='BUFFERED'""", self.owner).fetchone()

    def replay(self, request_id, mode, text, expected_run_id):
        row = self.db.execute("""SELECT i.batch_id,s.action,s.mode,i.text,t.kind,s.expected_run_id
            FROM local_submissions s JOIN inputs i ON i.id=s.input_id
            LEFT JOIN session_items t ON t.id=i.batch_id AND t.scope=s.scope AND t.session=s.session
            WHERE s.scope=? AND s.session=? AND s.request_id=?""", (*self.owner, request_id)).fetchone()
        if row:
            if row[2:] != (mode, text, 'foreground', expected_run_id):
                raise SubmissionConflict('请求 ID 已使用')
            return Submission(*row[:2])

    def route(self, parts, mode, request_id=None, *, strict=False, expected_run_id=None):
        claimed = None
        with transaction(self.db, immediate=True):
            if request_id is not None:
                old = self.replay(request_id, mode, parts[0][2], expected_run_id)
                if old:
                    return old
            self.check_owner()
            run = self.active
            steer = run and run.accepting and mode != 'queue'
            if expected_run_id is not None and (not steer or run.id != expected_run_id):
                raise ValueError('目标 Run 已失效或无法追加，请刷新后重试')
            if strict and mode == 'steer' and not steer:
                raise ValueError('没有可补充的任务')
            if steer:
                self.write(run.timeline_id, parts, mode, run.id)
                result = Submission(run.timeline_id, 'steered')
            else:
                pending = self.pending()
                held = bool((pending and pending[0][4]) or (run and run.requested))
                batch = self.enqueue(parts, held, mode=mode)
                if not run and (not pending or mode != 'queue'):
                    claimed = self.claim(batch)
                result = Submission(batch, 'started' if claimed else 'queued')
            if request_id is not None:
                self.db.execute("""INSERT INTO local_submissions
                    (scope,session,request_id,input_id,mode,action,expected_run_id) VALUES(?,?,?,?,?,?,?)""",
                    (*self.owner, request_id, parts[0][0], mode, result.action, expected_run_id))
        # SQLite must commit before waking a model or starting a worker.
        if steer:
            for _, _, text in parts:
                run.append_committed(text, mode == 'interrupt')
        elif claimed:
            self.manager._launch(claimed, False)
        else:
            self.advance()
        return result

    def claim(self, batch):
        # Consume the input and create its Run within the caller's write transaction.
        row = self.db.execute('SELECT limits_json FROM input_queue WHERE id=?', (batch,)).fetchone()
        moved = self.db.execute("""DELETE FROM input_queue WHERE id=? AND scope=? AND session=?
                                   AND status='PENDING'""", (batch, *self.owner)).rowcount
        if not moved:
            raise ValueError('输入已被领取或撤回')
        return self.manager._claim_foreground(self.key, batch, row[0])

    def resume_head(self, batch):
        """Only release the displayed foreground batch. Never start an unseen successor."""
        with transaction(self.db, immediate=True):
            self.check_owner()
            pending = self.pending()
            if (self.manager.closing or self.active or not pending or pending[0][0] != batch
                    or not pending[0][4]):
                raise ValueError('队首已改变、未暂停或前台忙碌')
            run = self.claim(batch)
        self.manager._launch(run, False)
        return run.id

    def activate(self, run):
        if run.key != self.key or self.active:
            raise RuntimeError('前台运行位置冲突')
        self.manager.active[self.key] = run

    def release(self, run):
        if self.active is run:
            del self.manager.active[self.key]
            self.advance()

    def advance(self):
        if self.manager.closing or self.active:
            return
        with transaction(self.db, immediate=True):
            if governance.policy(self.db)[0] or self.peer_running():
                return
            pending = self.pending()
            if not pending or pending[0][4]:
                return
            run = self.claim(pending[0][0])
        self.manager._launch(run, False)


def install_run_views(db):
    """v20: retire the mutable v1 mirrors. No new work is written to the archive."""
    for name in ('sync_run_version', 'project_run_metrics', 'legacy_token_adjustment',
                 'revoke_cancelled_checkpoint'):
        db.execute(f'DROP TRIGGER {name}')
    db.execute('DROP VIEW session_items')
    db.execute('DROP VIEW task_ops')
    # v14 imported attempts with a descending window. Its runs.rowid is not
    # chronological. Preserve the durable order used by v19 before retiring it.
    db.execute('ALTER TABLE runs ADD COLUMN execution_seq INTEGER')
    db.execute("""UPDATE runs SET execution_seq=coalesce(
        (SELECT rowid FROM task_runs WHERE id=runs.id),
        (SELECT coalesce(max(rowid),0) FROM task_runs)+runs.rowid)""")
    db.execute('CREATE UNIQUE INDEX execution_order ON runs(execution_seq)')
    db.execute("""CREATE TRIGGER assign_execution_order AFTER INSERT ON runs
        WHEN NEW.execution_seq IS NULL BEGIN
        UPDATE runs SET execution_seq=(SELECT coalesce(max(execution_seq),0)+1 FROM runs) WHERE id=NEW.id;
        END""")
    db.execute('ALTER TABLE runs ADD COLUMN answer TEXT')
    db.execute('ALTER TABLE runs ADD COLUMN retries INTEGER NOT NULL DEFAULT 0')
    db.execute('ALTER TABLE runs ADD COLUMN updated REAL')
    db.execute("ALTER TABLE input_queue ADD COLUMN kind TEXT NOT NULL DEFAULT 'foreground'")
    db.execute('ALTER TABLE input_queue ADD COLUMN limits_json TEXT')
    db.execute("""UPDATE input_queue SET limits_json=(SELECT limits_json FROM tasks WHERE id=input_queue.id)""")
    db.execute("""INSERT INTO input_queue(id,scope,session,status,held,updated,mode,kind,limits_json)
        SELECT id,scope,session,status,held,updated,'background',kind,limits_json FROM tasks
        WHERE kind='background' AND status='PENDING' AND NOT EXISTS
        (SELECT 1 FROM task_runs WHERE task=tasks.id)""")
    db.execute("""UPDATE inputs SET mode='background' WHERE batch_id IN
        (SELECT id FROM input_queue WHERE kind='background') AND run_id IS NULL""")
    # Only the last attempt can inherit the old batch's result and retry count.
    db.execute("""UPDATE runs SET (answer,retries,updated)=(
        SELECT t.answer,coalesce(t.retries,0),t.updated FROM tasks t WHERE t.id=runs.timeline_id)
        WHERE execution_seq IN (SELECT max(execution_seq) FROM runs WHERE parent_run_id IS NULL GROUP BY timeline_id)
        AND EXISTS (SELECT 1 FROM tasks WHERE id=runs.timeline_id)""")
    db.execute("""UPDATE runs SET answer=(SELECT answer FROM background_runs WHERE run_id=runs.id)
        WHERE id IN (SELECT run_id FROM background_runs)""")
    db.execute('ALTER TABLE background_runs DROP COLUMN answer')
    for table in ('tasks', 'task_runs'):
        if db.execute(f'SELECT 1 FROM {table} LIMIT 1').fetchone():
            db.execute(f'ALTER TABLE {table} RENAME TO archive_v19_{table}')
        else:
            db.execute(f'DROP TABLE {table}')
    db.execute("""CREATE TRIGGER withdraw_answer AFTER UPDATE OF status ON input_queue
        WHEN NEW.status='CANCELLED' AND NEW.mode='answer' BEGIN
        UPDATE run_checkpoints SET revoked=1 WHERE consumed_by IS NULL AND run_id IN (
            SELECT run_id FROM run_questions WHERE batch_id=NEW.id AND answer IS NOT NULL);
        END""")
    db.execute("""CREATE INDEX run_heads ON runs(timeline_id,execution_seq) WHERE parent_run_id IS NULL""")
    install_run_heads(db)
    db.execute("""CREATE VIEW session_items AS
        SELECT id,scope,session,kind,status,phase,reason,0 AS held,updated,retries FROM run_heads_view h
        WHERE NOT EXISTS (SELECT 1 FROM input_queue WHERE id=h.id)
        UNION ALL SELECT id,scope,session,kind,status,NULL,
            CASE WHEN status='CANCELLED' THEN 'USER_STOP' END,held,updated,0
        FROM input_queue WHERE status!='ARCHIVED'""")
    # Legacy read-only SQL. Rootless input receipts and children are not v1 tasks.
    db.execute("""CREATE VIEW tasks AS SELECT h.rowid,h.id,h.scope,h.session,h.status,h.phase,h.reason,
        'UNKNOWN' AS outcome,h.kind,NULL AS parent,coalesce(r.ceiling_json,r.limits_json) AS limits_json,
        h.updated,r.pid,h.retries,r.version,h.answer,r.guard,0 AS held
        FROM run_heads_view h JOIN runs r ON r.id=h.run_id WHERE h.id!=h.run_id""")
    db.execute("""CREATE VIEW task_runs AS SELECT execution_seq AS rowid,id,timeline_id AS task,started,elapsed,
        iterations,calls,tools,tokens,incomplete,reason,result_key FROM runs
        WHERE parent_run_id IS NULL AND timeline_id!=id""")
    db.execute("""CREATE VIEW task_ops AS SELECT o.rowid AS rowid,o.id,r.timeline_id AS task,o.run_id AS run,
        o.batch,o.call_id,o.name,o.args,o.state,o.result,o.model_text,o.ref
        FROM operations o JOIN runs r ON r.id=o.run_id""")


def install_run_heads(db):
    """Keep the original run outcome while projecting queued answers and revoked checkpoints."""
    db.execute("""CREATE VIEW run_heads_view AS
        SELECT r.execution_seq AS rowid,r.timeline_id AS id,r.id AS run_id,r.scope,r.session,r.mode AS kind,
          CASE WHEN c.revoked THEN 'CANCELLED'
               WHEN pending.id IS NOT NULL THEN 'PENDING'
               WHEN r.status='WAITING_USER' AND q.answer IS NOT NULL THEN 'INTERRUPTED'
               ELSE r.status END AS status,r.phase,
          CASE WHEN c.revoked THEN 'USER_STOP'
               WHEN pending.id IS NOT NULL THEN NULL
               WHEN r.status='WAITING_USER' AND q.answer IS NOT NULL THEN 'BUDGET_LIMIT'
               WHEN r.status='WAITING_USER' THEN q.code ELSE r.reason END AS reason,
          coalesce(r.updated,r.ended,r.started) AS updated,r.retries,r.answer
        FROM runs r LEFT JOIN run_checkpoints c ON c.run_id=r.id
        LEFT JOIN run_questions q ON q.run_id=r.id
        LEFT JOIN input_queue pending ON pending.id=q.batch_id AND pending.mode='answer'
            AND pending.status='PENDING' AND q.answer IS NOT NULL
        WHERE r.parent_run_id IS NULL AND r.archived=0 AND NOT EXISTS (
            SELECT 1 FROM runs n WHERE n.timeline_id=r.timeline_id AND n.parent_run_id IS NULL
              AND n.execution_seq>r.execution_seq)""")
