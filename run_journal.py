"""Run-owned tool journal. Only an explicit continuation inherits execution evidence."""

import sqlite3


# One binding (the reading run). Never follow parent/child or sibling links.
# v15 snapshots carry the older attempts visible at upgrade, without guessing
# which one was a retry. UNION bounds traversal even on a damaged cycle.
HISTORY = """WITH RECURSIVE chain(id,previous,scope,session) AS (
    SELECT id,coalesce(resumed_from,retry_of),scope,session FROM runs WHERE id=? AND archived=0
    UNION
    SELECT r.id,coalesce(r.resumed_from,r.retry_of),r.scope,r.session FROM runs r JOIN chain c
      ON r.id=c.previous AND r.scope=c.scope AND r.session=c.session WHERE r.archived=0
), history(id) AS (
    SELECT id FROM chain UNION
    SELECT r.id FROM chain c JOIN prior_attempts a ON a.anchor=c.id
      JOIN runs r ON r.id=a.run_id AND r.scope=c.scope AND r.session=c.session WHERE r.archived=0
) """


def install(db):
    # New writes never touch this temporary migration map.
    db.execute("""CREATE TEMP TABLE last_attempt AS SELECT task,id FROM task_runs
                  WHERE rowid IN (SELECT max(rowid) FROM task_runs GROUP BY task)""")
    db.execute('CREATE UNIQUE INDEX temp.last_task ON last_attempt(task)')
    db.execute('CREATE UNIQUE INDEX temp.last_id ON last_attempt(id)')
    db.execute("""CREATE TABLE prior_attempts(anchor TEXT NOT NULL,run_id TEXT NOT NULL,
                  PRIMARY KEY(anchor,run_id))""")
    db.execute("""INSERT INTO prior_attempts SELECT l.id,r.id FROM last_attempt l
                  JOIN task_runs r ON r.task=l.task WHERE r.id!=l.id""")
    # Inputs from before v15 have no recorded receiving run. Expose them as
    # inherited context only, keeping run_id NULL in their original rows.
    db.execute('ALTER TABLE inputs ADD COLUMN inherited_by TEXT')
    db.execute("""UPDATE inputs SET inherited_by=(SELECT id FROM last_attempt WHERE task=inputs.batch_id)
                  WHERE run_id IS NULL AND mode IS NULL""")
    db.execute('CREATE INDEX inherited_inputs ON inputs(inherited_by) WHERE inherited_by IS NOT NULL')
    db.execute('ALTER TABLE runs ADD COLUMN archived INTEGER NOT NULL DEFAULT 0')
    db.execute('ALTER TABLE runs ADD COLUMN version INTEGER NOT NULL DEFAULT 1')
    db.execute('ALTER TABLE runs ADD COLUMN guard TEXT')
    db.execute('ALTER TABLE runs ADD COLUMN last_turn INTEGER')
    db.execute("""UPDATE runs SET archived=1 WHERE id IN (
        SELECT r.id FROM task_runs r JOIN tasks t ON r.task=t.id WHERE t.kind='archived')""")
    db.execute("""UPDATE runs SET (version,guard,last_turn)=(
        SELECT t.version,t.guard,h.last_turn FROM last_attempt a JOIN tasks t ON a.task=t.id
        LEFT JOIN history_limits h ON h.task=t.id WHERE a.id=runs.id)
        WHERE id IN (SELECT id FROM last_attempt)""")
    # Old clients can still revoke a pending approval by changing the version.
    db.execute("""CREATE TRIGGER sync_run_version AFTER UPDATE OF version ON tasks BEGIN
        UPDATE runs SET version=NEW.version WHERE id=(
            SELECT id FROM task_runs WHERE task=NEW.id ORDER BY rowid DESC LIMIT 1);
        END""")
    _operations(db)
    _plans(db)
    _backups(db)
    db.execute('DROP TABLE temp.last_attempt')


def _operations(db):
    if db.execute("""SELECT 1 FROM task_ops o LEFT JOIN task_runs r ON r.id=o.run AND r.task=o.task
                     LEFT JOIN runs e ON e.id=r.id WHERE e.id IS NULL LIMIT 1""").fetchone():
        raise sqlite3.IntegrityError('工具操作缺少匹配的执行记录')
    db.execute("""CREATE TABLE operations(
        id TEXT PRIMARY KEY NOT NULL, run_id TEXT NOT NULL, batch INTEGER NOT NULL,
        call_id TEXT NOT NULL, name TEXT NOT NULL, args TEXT NOT NULL, state TEXT NOT NULL,
        result TEXT, model_text TEXT, ref TEXT)""")
    db.execute("""INSERT INTO operations(rowid,id,run_id,batch,call_id,name,args,state,result,model_text,ref)
                  SELECT rowid,id,run,batch,call_id,name,args,state,result,model_text,ref FROM task_ops""")
    db.execute('CREATE INDEX operations_run ON operations(run_id,state)')
    db.execute('DROP TABLE task_ops')
    db.execute("""CREATE VIEW task_ops AS SELECT o.rowid AS rowid,o.id,r.task,o.run_id AS run,
                  o.batch,o.call_id,o.name,o.args,o.state,o.result,o.model_text,o.ref
                  FROM operations o JOIN task_runs r ON r.id=o.run_id""")
    db.execute("""CREATE TRIGGER operation_owner BEFORE INSERT ON operations WHEN NOT EXISTS (
        SELECT 1 FROM runs WHERE id=NEW.run_id AND status='RUNNING' AND archived=0)
        BEGIN SELECT RAISE(ABORT,'inactive operation owner'); END""")
    db.execute("""CREATE TRIGGER operation_identity BEFORE UPDATE OF id,run_id ON operations
        BEGIN SELECT RAISE(ABORT,'immutable operation owner'); END""")


def _plans(db):
    # Old plans lack a producer ID. Preserve them as inherited snapshots, not
    # as fresh evidence produced by the last attempt.
    for table in ('plans', 'plan_checks'):
        if db.execute(f"""SELECT 1 FROM {table} p LEFT JOIN last_attempt a ON a.task=p.task
                          WHERE a.id IS NULL LIMIT 1""").fetchone():
            raise sqlite3.IntegrityError('执行计划缺少对应的运行记录')
        db.execute(f'UPDATE {table} SET task=(SELECT id FROM last_attempt WHERE task={table}.task)')
        db.execute(f'ALTER TABLE {table} RENAME COLUMN task TO run_id')
        db.execute(f'ALTER TABLE {table} ADD COLUMN inherited INTEGER NOT NULL DEFAULT 0')
        db.execute(f'UPDATE {table} SET inherited=1')
    db.execute('CREATE INDEX checks_run ON plan_checks(run_id)')
    db.execute('ALTER TABLE task_questions RENAME TO run_questions')
    db.execute('CREATE INDEX question_answers ON run_questions(answer)')
    db.execute('ALTER TABLE run_questions RENAME COLUMN task TO batch_id')
    db.execute('ALTER TABLE run_questions RENAME COLUMN delivery TO run_id')
    db.execute("""CREATE VIEW task_questions AS SELECT code,batch_id AS task,run_id AS delivery,
                  goal,body,options,expires,answer,changed FROM run_questions""")


def _backups(db):
    # Legacy backups cannot be linked to an operation reliably. Keep the original
    # owner and bytes, but never infer an op from a path or timestamp.
    db.execute('ALTER TABLE file_backups RENAME COLUMN task TO legacy_task')
    db.execute('ALTER TABLE file_backups ADD COLUMN op TEXT')
    db.execute('ALTER TABLE file_backups ADD COLUMN scope TEXT')
    db.execute('ALTER TABLE file_backups ADD COLUMN session TEXT')
    db.execute('ALTER TABLE file_backups ADD COLUMN archived INTEGER NOT NULL DEFAULT 0')
    db.execute("""UPDATE file_backups SET (scope,session,archived)=(
        SELECT scope,session,kind='archived' FROM tasks WHERE id=file_backups.legacy_task)
        WHERE legacy_task IN (SELECT id FROM tasks)""")
    db.execute('CREATE UNIQUE INDEX backup_operation ON file_backups(op) WHERE op IS NOT NULL')
    db.execute('CREATE INDEX backups_session ON file_backups(scope,session,archived)')


def revision(db, uid):
    """A clarifying answer does not change the goal unless explicitly marked as a change."""
    return db.execute(HISTORY + """SELECT count(*) FROM inputs i
        WHERE (i.run_id IN history OR i.inherited_by IN history)
        AND NOT EXISTS (SELECT 1 FROM run_questions q WHERE q.answer=i.id AND q.changed=0)""",
        (uid,)).fetchone()[0]
