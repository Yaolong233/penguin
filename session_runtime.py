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
            WHERE scope=? AND session=? AND status='PENDING' ORDER BY rowid""",
            self.owner).fetchall()

    def hold(self, value, *, startup=False):
        with transaction(self.db, immediate=True):
            if startup and self.peer_running():
                return False
            self.check_owner()
            if startup:
                # A local process may have died during the debounce window.
                self.db.execute("""UPDATE tasks SET status='PENDING'
                    WHERE scope=? AND session=? AND kind='foreground' AND status='BUFFERED'""", self.owner)
                self.db.execute("""UPDATE input_queue SET status='PENDING'
                    WHERE scope=? AND session=? AND status='BUFFERED'""", self.owner)
            values = (int(value), *self.owner)
            self.db.execute("""UPDATE input_queue SET held=? WHERE scope=? AND session=?
                               AND status='PENDING'""", values)
            self.db.execute("""UPDATE tasks SET held=? WHERE scope=? AND session=?
                               AND status='PENDING' AND kind='foreground'""", values)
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

    def replay(self, request_id, mode, text):
        row = self.db.execute("""SELECT i.batch_id,s.action,s.mode,i.text,t.kind
            FROM local_submissions s JOIN inputs i ON i.id=s.input_id
            LEFT JOIN session_items t ON t.id=i.batch_id AND t.scope=s.scope AND t.session=s.session
            WHERE s.scope=? AND s.session=? AND s.request_id=?""", (*self.owner, request_id)).fetchone()
        if row:
            if row[2:] != (mode, text, 'foreground'):
                raise SubmissionConflict('请求 ID 已使用')
            return Submission(*row[:2])

    def route(self, parts, mode, request_id=None, *, strict=False):
        run = self.active
        claimed = None
        with transaction(self.db, immediate=True):
            if request_id is not None:
                old = self.replay(request_id, mode, parts[0][2])
                if old:
                    return old
            self.check_owner()
            steer = run and run.accepting and mode != 'queue'
            if strict and mode == 'steer' and not steer:
                raise ValueError('没有可补充的任务')
            if steer:
                self.write(run.task, parts, mode, run.id)
                result = Submission(run.task, 'steered')
            else:
                pending = self.pending()
                held = bool((pending and pending[0][4]) or (run and run.requested))
                batch = self.enqueue(parts, held, mode=mode)
                if not run and (not pending or mode != 'queue'):
                    claimed = self.claim(batch)
                result = Submission(batch, 'started' if claimed else 'queued')
            if request_id is not None:
                self.db.execute('INSERT INTO local_submissions VALUES(?,?,?,?,?,?)',
                                (*self.owner, request_id, parts[0][0], mode, result.action))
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
        # Caller holds BEGIN IMMEDIATE. Only the v1 execution adapter needs a task row.
        moved = self.db.execute("""DELETE FROM input_queue WHERE id=? AND scope=? AND session=?
                                   AND status='PENDING'""", (batch, *self.owner)).rowcount
        if not moved:
            raise ValueError('输入已被领取或撤回')
        return self.manager._claim_foreground(self.key, batch)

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
