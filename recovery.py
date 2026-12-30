"""Durable execution checkpoints and crash settlement. Caller owns the write transaction."""

import os
import time

from run_journal import HISTORY
from storage import transaction


def install(db):
    # From v17 onwards Run owns lifecycle transitions. Keep v1 status as a projection.
    db.execute('DROP TRIGGER sync_run_state')
    db.execute('ALTER TABLE runs ADD COLUMN ceiling_json TEXT')
    db.execute("""UPDATE runs SET ceiling_json=coalesce((
        SELECT t.limits_json FROM tasks t JOIN task_runs a ON a.task=t.id WHERE a.id=runs.id
    ),limits_json)""")
    db.execute("""CREATE TABLE run_checkpoints(
        run_id TEXT PRIMARY KEY NOT NULL, version INTEGER NOT NULL, status TEXT NOT NULL,
        created REAL NOT NULL, last_turn INTEGER, guard TEXT, ceiling_json TEXT,
        consumed_by TEXT UNIQUE, revoked INTEGER NOT NULL DEFAULT 0)""")
    db.execute("""CREATE UNIQUE INDEX runs_retry ON runs(retry_of) WHERE retry_of IS NOT NULL""")
    # Only the current attempt of an old work item is eligible. Inputs, plans,
    # evidence and operations stay in their journals, reachable by run_id.
    db.execute("""INSERT INTO run_checkpoints(run_id,version,status,created,last_turn,guard,ceiling_json)
        SELECT r.id,r.version,r.status,coalesce(r.ended,r.started),r.last_turn,r.guard,r.ceiling_json
        FROM runs r WHERE r.archived=0 AND r.status IN ('PAUSED','INTERRUPTED','FAILED','WAITING_USER')
          AND NOT EXISTS (SELECT 1 FROM runs n WHERE n.resumed_from=r.id OR n.retry_of=r.id)
          AND NOT EXISTS (SELECT 1 FROM task_runs a JOIN tasks t ON t.id=a.task WHERE a.id=r.id
              AND (t.status IN ('CANCELLED','COMPLETED') OR EXISTS (
                  SELECT 1 FROM task_runs later WHERE later.task=a.task AND later.rowid>a.rowid)))""")
    db.execute("""CREATE TRIGGER save_run_checkpoint AFTER UPDATE OF status ON runs
        WHEN NEW.status IN ('PAUSED','INTERRUPTED','FAILED','WAITING_USER')
          AND OLD.status!=NEW.status AND NEW.archived=0 BEGIN
        INSERT INTO run_checkpoints(run_id,version,status,created,last_turn,guard,ceiling_json)
        VALUES(NEW.id,NEW.version,NEW.status,coalesce(NEW.ended,NEW.started),NEW.last_turn,
               NEW.guard,coalesce(NEW.ceiling_json,NEW.limits_json));
        END""")
    # Consume in the same statement as the successor insert, including for
    # callers outside TaskManager. A failed insert cannot spend a checkpoint.
    db.execute("""CREATE TRIGGER claim_run_checkpoint AFTER INSERT ON runs
        WHEN NEW.resumed_from IS NOT NULL OR NEW.retry_of IS NOT NULL BEGIN
        UPDATE run_checkpoints SET consumed_by=NEW.id
        WHERE run_id=coalesce(NEW.resumed_from,NEW.retry_of) AND consumed_by IS NULL AND revoked=0
          AND EXISTS (SELECT 1 FROM runs r WHERE r.id=run_checkpoints.run_id AND r.archived=0
            AND r.scope=NEW.scope AND r.session=NEW.session AND r.mode=NEW.mode
            AND r.status=run_checkpoints.status AND r.version=run_checkpoints.version
            AND ((NEW.retry_of IS NOT NULL AND r.status='FAILED') OR
                 (NEW.resumed_from IS NOT NULL AND (r.status IN ('INTERRUPTED','PAUSED') OR
                    (r.status='WAITING_USER' AND EXISTS (
                        SELECT 1 FROM run_questions q WHERE q.run_id=r.id AND q.answer IS NOT NULL))))));
        SELECT CASE WHEN changes()!=1 THEN RAISE(ABORT,'invalid or spent run checkpoint') END;
        UPDATE runs SET (guard,last_turn,ceiling_json)=(
            SELECT guard,last_turn,ceiling_json FROM run_checkpoints WHERE consumed_by=NEW.id)
            WHERE id=NEW.id;
        END""")
    db.execute("""CREATE TRIGGER revoke_archived_checkpoint AFTER UPDATE OF archived ON runs
        WHEN NEW.archived=1 BEGIN
        UPDATE run_checkpoints SET revoked=1 WHERE run_id=NEW.id AND consumed_by IS NULL;
        END""")
    db.execute("""CREATE TRIGGER revoke_cancelled_checkpoint AFTER UPDATE OF status ON tasks
        WHEN NEW.status='CANCELLED' BEGIN
        UPDATE run_checkpoints SET revoked=1 WHERE consumed_by IS NULL
          AND run_id IN (SELECT id FROM task_runs WHERE task=NEW.id);
        END""")


def latest(db, batch):
    return db.execute("""SELECT r.id,r.status FROM task_runs a LEFT JOIN runs r ON r.id=a.id
                         WHERE a.task=? ORDER BY a.rowid DESC LIMIT 1""", (batch,)).fetchone()


def checkpoint(db, owner, uid):
    return db.execute("""SELECT c.status,c.ceiling_json FROM run_checkpoints c JOIN runs r ON r.id=c.run_id
        WHERE r.scope=? AND r.session=? AND r.id=? AND r.archived=0 AND c.revoked=0
          AND c.consumed_by IS NULL AND r.version=c.version AND r.status=c.status""",
        (*owner, uid)).fetchone()


def check_operations(db, uid, policy, *, automatic=False):
    for (name,) in db.execute(HISTORY + """SELECT name FROM operations WHERE run_id IN history
                                         AND state IN ('UNKNOWN','RUNNING')""", (uid,)):
        tool = policy(name)
        if automatic or tool.side_effect or not tool.safe_retry:
            raise ValueError(f'{name} 结果未知，已阻止续跑。请先核验操作，再用新任务接续。')


def settle(db, uid, status, reason, *, crash=False):
    """Close one live attempt, revoke outstanding decisions and freeze its checkpoint."""
    changed = db.execute("""UPDATE runs SET status=?,reason=?,ended=?,pid=NULL,
        incomplete=max(incomplete,?) WHERE id=? AND archived=0
        AND status IN ('RUNNING','PAUSING','CANCELLING')""",
        (status, 'WAITING_USER' if status == 'WAITING_USER' else reason, time.time(), int(crash), uid))
    if not changed.rowcount:
        raise ValueError('本次执行已结束')
    db.execute("""UPDATE tool_decisions SET decision='CANCELLED',decided=?
        WHERE decision='WAITING' AND op IN (SELECT id FROM operations WHERE run_id=?)""", (time.time(), uid))
    db.execute("""UPDATE operations SET state=CASE state WHEN 'RUNNING' THEN 'UNKNOWN' ELSE 'CANCELLED' END
                  WHERE run_id=? AND state IN ('RUNNING','PENDING')""", (uid,))
    db.execute('UPDATE task_runs SET reason=?,incomplete=max(incomplete,?) WHERE id=?',
               (reason, int(crash), uid))


def recover(db, scope, *, notify_interruption=False):
    """Only settle dead owners. Recheck the exact run after obtaining the SQLite write lock."""
    rows = db.execute("""SELECT id,status,pid,reason FROM runs WHERE scope=? AND archived=0
                         AND status IN ('RUNNING','PAUSING','CANCELLING')""", (scope,)).fetchall()
    for uid, status, pid, reason in rows:
        if pid:
            try:
                os.kill(pid, 0)
                continue
            except PermissionError:
                continue
            except ProcessLookupError:
                pass
        with transaction(db, immediate=True):
            if not db.execute("""SELECT 1 FROM runs WHERE id=? AND scope=? AND status=? AND pid IS ?
                                 AND archived=0""", (uid, scope, status, pid)).fetchone():
                continue
            final = 'INTERRUPTED'
            if status == 'CANCELLING':
                final = 'CANCELLED'
            elif status == 'PAUSING' and reason == 'USER_PAUSE':
                final = 'PAUSED'
            cause = reason if status != 'RUNNING' and reason else 'PROCESS_CRASH'
            settle(db, uid, final, cause, crash=True)
            row = db.execute('SELECT task FROM task_runs WHERE id=?', (uid,)).fetchone()
            if not row or latest(db, row[0])[0] != uid:
                continue
            task = row[0]
            db.execute("UPDATE tasks SET status=?,reason=?,pid=NULL WHERE id=?", (final, cause, task))
            db.execute("""UPDATE delegations SET state=? WHERE parent=? AND state IN ('RUNNING','PENDING')""",
                       ('CANCELLED' if final == 'CANCELLED' else 'PENDING', task))
            if notify_interruption and final == 'INTERRUPTED':
                db.execute("""INSERT INTO deliveries(id,task,scope,session,body)
                    SELECT ?,id,scope,session,? FROM tasks WHERE id=?""",
                    (uid, '任务意外中断，未自动重跑，请联系助手所有者检查运行记录。', task))
