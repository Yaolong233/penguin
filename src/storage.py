"""SQLite schema and transaction boundaries shared by the local assistant."""

from contextlib import contextmanager
import sqlite3
from pathlib import Path


DEFAULT_DATABASE = Path(__file__).resolve().parents[1] / '.sessions.sqlite3'


@contextmanager
def transaction(db, *, immediate=False):
    """A claim must commit before launching a worker. Never nest those writes."""
    if db.in_transaction:
        if immediate:
            raise ValueError('任务领取和数据库升级需要独立事务')
        db.execute('SAVEPOINT penguin_write')
        try:
            yield
        except BaseException:
            db.execute('ROLLBACK TO penguin_write')
            raise
        finally:
            db.execute('RELEASE penguin_write')
        return
    with db:
        db.execute('BEGIN IMMEDIATE' if immediate else 'BEGIN')
        yield


def _sessions(db):
    db.execute('CREATE TABLE IF NOT EXISTS turns(root TEXT, name TEXT, q TEXT, a TEXT)')
    # Existing row IDs (including /reset boundaries) stay unchanged.
    columns = {row[1] for row in db.execute('PRAGMA table_info(turns)')}
    if 'created_at' not in columns:
        db.execute('ALTER TABLE turns ADD COLUMN created_at REAL')
    db.execute("""CREATE TABLE IF NOT EXISTS checkpoints(
        scope TEXT NOT NULL, name TEXT NOT NULL, first_turn INTEGER NOT NULL,
        last_turn INTEGER NOT NULL, summary TEXT NOT NULL,
        PRIMARY KEY(scope,name,last_turn))""")
    if 'exchanges' not in columns:
        db.execute("ALTER TABLE turns ADD COLUMN exchanges TEXT NOT NULL DEFAULT '[]'")
    if 'result_key' not in columns:
        db.execute('ALTER TABLE turns ADD COLUMN result_key TEXT')
    if 'delivered' not in columns:
        db.execute('ALTER TABLE turns ADD COLUMN delivered INTEGER NOT NULL DEFAULT 0')
    db.execute('UPDATE turns SET result_key=lower(hex(randomblob(16))) WHERE result_key IS NULL')
    db.execute('CREATE UNIQUE INDEX IF NOT EXISTS turns_key ON turns(result_key)')
    db.execute("""CREATE TABLE IF NOT EXISTS sessions(
        scope TEXT, name TEXT, active INTEGER DEFAULT 0, after_turn INTEGER DEFAULT 0,
        PRIMARY KEY(scope, name))""")
    db.execute('CREATE INDEX IF NOT EXISTS turns_by_session ON turns(root,name)')
    db.execute(
        'INSERT OR IGNORE INTO sessions(scope,name) SELECT root,name FROM turns GROUP BY root,name ORDER BY min(rowid)'
    )


def _constraints(db):
    db.execute("""CREATE TABLE IF NOT EXISTS session_constraints(
        scope TEXT NOT NULL, name TEXT NOT NULL, source INTEGER NOT NULL,
        id TEXT NOT NULL, quote TEXT NOT NULL, priority INTEGER NOT NULL,
        related TEXT NOT NULL, status TEXT NOT NULL, changed_by TEXT, expires REAL,
        PRIMARY KEY(scope,name,id))""")


def _tasks(db):
    db.execute("""CREATE TABLE IF NOT EXISTS tasks(
        id TEXT PRIMARY KEY, scope TEXT NOT NULL, session TEXT NOT NULL,
        status TEXT NOT NULL, phase TEXT, reason TEXT, outcome TEXT DEFAULT 'UNKNOWN',
        kind TEXT DEFAULT 'foreground', parent TEXT, limits_json TEXT NOT NULL,
        updated REAL NOT NULL, pid INTEGER, retries INTEGER DEFAULT 0, version INTEGER DEFAULT 1,
        answer TEXT, guard TEXT, held INTEGER DEFAULT 0)""")
    db.execute("""CREATE INDEX IF NOT EXISTS tasks_by_scope ON tasks(scope,session,status)""")
    db.execute("""CREATE UNIQUE INDEX IF NOT EXISTS one_foreground ON tasks(scope,session)
        WHERE status IN ('RUNNING','PAUSING','CANCELLING') AND kind='foreground'""")
    db.execute("""CREATE TABLE IF NOT EXISTS task_inputs(
        id TEXT PRIMARY KEY, task TEXT NOT NULL, received REAL NOT NULL, text TEXT NOT NULL)""")
    db.execute("""CREATE INDEX IF NOT EXISTS inputs_by_task ON task_inputs(task)""")
    db.execute("""CREATE TABLE IF NOT EXISTS task_runs(
        id TEXT PRIMARY KEY, task TEXT NOT NULL, started REAL NOT NULL, elapsed REAL DEFAULT 0,
        iterations INTEGER DEFAULT 0, calls INTEGER DEFAULT 0, tools INTEGER DEFAULT 0,
        tokens INTEGER DEFAULT 0, incomplete INTEGER DEFAULT 0, reason TEXT, result_key TEXT)""")
    db.execute("""CREATE INDEX IF NOT EXISTS runs_by_task ON task_runs(task)""")
    db.execute("""CREATE TABLE IF NOT EXISTS task_ops(
        id TEXT PRIMARY KEY, task TEXT NOT NULL, run TEXT NOT NULL, batch INTEGER NOT NULL,
        call_id TEXT NOT NULL, name TEXT NOT NULL, args TEXT NOT NULL, state TEXT NOT NULL,
        result TEXT, model_text TEXT, ref TEXT)""")
    db.execute("""CREATE TABLE IF NOT EXISTS tool_decisions(
        op TEXT PRIMARY KEY, code TEXT, decision TEXT NOT NULL, created REAL NOT NULL, decided REAL)""")
    db.execute("""CREATE INDEX IF NOT EXISTS ops_by_task ON task_ops(task)""")


def _files(db):
    db.execute("""CREATE TABLE IF NOT EXISTS file_backups(
        id TEXT PRIMARY KEY, task TEXT, path TEXT, original BLOB, after_hash TEXT, created REAL)""")


def ensure_memory_schema(db):
    """Support standalone MemoryStore connections outside the application."""
    with transaction(db):
        _memory_schema(db)


def _memory_schema(db):
    db.execute("""CREATE TABLE IF NOT EXISTS memory_hits(
        scope TEXT NOT NULL,id TEXT NOT NULL,last_hit REAL NOT NULL,PRIMARY KEY(scope,id))""")
    db.execute("""CREATE TABLE IF NOT EXISTS memory_sources(
        scope TEXT NOT NULL,owner TEXT NOT NULL,id TEXT NOT NULL,kind TEXT NOT NULL,
        topic TEXT NOT NULL,value TEXT NOT NULL,session TEXT NOT NULL,updated REAL NOT NULL,
        PRIMARY KEY(scope,owner,id))""")

    db.execute("""CREATE TABLE IF NOT EXISTS long_term_memory(
        scope TEXT NOT NULL,id TEXT NOT NULL,kind TEXT NOT NULL,topic TEXT NOT NULL,
        value TEXT NOT NULL,session TEXT NOT NULL,updated REAL NOT NULL,expires REAL,
        topic_key TEXT NOT NULL, value_key TEXT NOT NULL,
        PRIMARY KEY(scope,id), UNIQUE(scope,kind,topic_key))""")

    db.execute("""CREATE TABLE IF NOT EXISTS memory_learning(
        scope TEXT NOT NULL,topic TEXT NOT NULL,state TEXT NOT NULL,
        id TEXT,value TEXT,session TEXT,seen REAL,
        PRIMARY KEY(scope,topic), UNIQUE(scope,id))""")

    db.execute("""CREATE TABLE IF NOT EXISTS memory_proposals(
        scope TEXT NOT NULL,id TEXT NOT NULL,kind TEXT NOT NULL,topic TEXT NOT NULL,
        value TEXT NOT NULL,session TEXT NOT NULL,created REAL NOT NULL,digest TEXT NOT NULL,
        PRIMARY KEY(scope,id), UNIQUE(scope,digest))""")
    db.execute("""CREATE TABLE IF NOT EXISTS memory_ignored(
        scope TEXT NOT NULL,digest TEXT NOT NULL,PRIMARY KEY(scope,digest))""")

    db.execute("""CREATE TABLE IF NOT EXISTS memory_vectors(
        scope TEXT NOT NULL,provider TEXT NOT NULL,id TEXT NOT NULL,vector BLOB NOT NULL,
        PRIMARY KEY(scope,provider,id))""")
    db.execute("""CREATE TRIGGER IF NOT EXISTS remove_memory_vectors AFTER DELETE ON long_term_memory
        BEGIN DELETE FROM memory_vectors WHERE scope=OLD.scope AND id=OLD.id; END""")


def init_search(db):
    # Only index archived turns. Some system SQLite builds omit FTS5/trigram.
    try:
        db.execute("""CREATE VIRTUAL TABLE IF NOT EXISTS history_fts USING
            fts5(q,a,exchanges,content='',tokenize='trigram')""")
    except sqlite3.OperationalError as exc:
        if 'no such module' not in str(exc) and 'tokenizer' not in str(exc):
            raise


def _version_one(db):
    _sessions(db)
    _constraints(db)
    _tasks(db)
    _files(db)
    _memory_schema(db)


def _version_two(db):
    # A platform event is unique within a workspace, account, conversation and sender.
    db.execute("""CREATE TABLE channel_events(
        scope TEXT NOT NULL, event TEXT NOT NULL, input_id TEXT NOT NULL UNIQUE,
        PRIMARY KEY(scope,event))""")
    db.execute("""CREATE UNIQUE INDEX one_buffer ON tasks(scope,session)
        WHERE status='BUFFERED' AND kind='foreground'""")
    db.execute("""CREATE TABLE deliveries(
        id TEXT PRIMARY KEY, task TEXT NOT NULL, scope TEXT NOT NULL, session TEXT NOT NULL,
        body TEXT NOT NULL, state TEXT NOT NULL DEFAULT 'PENDING', attempts INTEGER NOT NULL DEFAULT 0,
        due REAL NOT NULL DEFAULT 0, lease TEXT, receipt TEXT, error TEXT)""")
    db.execute('CREATE INDEX deliveries_by_route ON deliveries(scope,session,state,due)')


def _version_three(db):
    db.execute('CREATE TABLE IF NOT EXISTS feishu_progress(delivery TEXT PRIMARY KEY,sent INTEGER NOT NULL)')
    db.execute("""CREATE TRIGGER IF NOT EXISTS clear_feishu_progress AFTER UPDATE OF state ON deliveries
        WHEN NEW.state IN ('ACKED','CANCELLED')
        BEGIN DELETE FROM feishu_progress WHERE delivery=NEW.id; END""")


def _version_four(db):
    db.execute('CREATE TABLE IF NOT EXISTS reply_context(input_id TEXT PRIMARY KEY,token TEXT NOT NULL)')
    db.execute('CREATE TABLE IF NOT EXISTS chat_cursor(scope TEXT PRIMARY KEY,cursor TEXT NOT NULL)')
    db.execute('CREATE TABLE IF NOT EXISTS chat_progress(delivery TEXT PRIMARY KEY,sent INTEGER NOT NULL)')
    db.execute("""CREATE TRIGGER IF NOT EXISTS clear_chat_progress AFTER UPDATE OF state ON deliveries
        WHEN NEW.state IN ('ACKED','CANCELLED')
        BEGIN DELETE FROM chat_progress WHERE delivery=NEW.id; END""")


def _version_five(db):
    db.execute("""CREATE TABLE IF NOT EXISTS research_slots(
        id TEXT PRIMARY KEY, pid INTEGER NOT NULL)""")
    # Internal reports have no route, conversation, or outbox of their own.
    db.execute("""CREATE TABLE IF NOT EXISTS delegations(
        id TEXT PRIMARY KEY, parent TEXT NOT NULL, revision INTEGER NOT NULL,
        op TEXT NOT NULL UNIQUE, spec TEXT NOT NULL, state TEXT NOT NULL,
        run TEXT, report TEXT, calls INTEGER DEFAULT 0, tokens INTEGER DEFAULT 0,
        UNIQUE(parent,revision,spec))""")
    db.execute("""CREATE TRIGGER IF NOT EXISTS cancel_delegations AFTER UPDATE OF status ON tasks
        WHEN NEW.status='CANCELLED'
        BEGIN UPDATE delegations SET state='CANCELLED' WHERE parent=NEW.id
        AND state IN ('PENDING','RUNNING'); END""")


def _version_six(db):
    db.execute("""CREATE TABLE IF NOT EXISTS operation_intents(
        op TEXT PRIMARY KEY, path TEXT, expected TEXT, original TEXT)""")
    db.execute("""CREATE TABLE IF NOT EXISTS plans(
        task TEXT, goal INTEGER, version INTEGER, steps TEXT, PRIMARY KEY(task,goal,version))""")
    db.execute("""CREATE TABLE IF NOT EXISTS plan_checks(
        task TEXT, version INTEGER, signature TEXT)""")
    db.execute("""CREATE TABLE IF NOT EXISTS task_questions(
        code TEXT PRIMARY KEY, task TEXT, delivery TEXT UNIQUE, goal INTEGER, body TEXT,
        options TEXT, expires REAL, answer TEXT, changed INTEGER DEFAULT 0)""")
    db.execute("""CREATE UNIQUE INDEX IF NOT EXISTS open_question ON task_questions(task)
        WHERE answer IS NULL""")
    db.execute('CREATE INDEX IF NOT EXISTS questions_by_task ON task_questions(task,answer)')
    db.execute("""CREATE TABLE IF NOT EXISTS delivery_sources(delivery TEXT PRIMARY KEY,input_id TEXT)""")
    db.execute("""CREATE TABLE IF NOT EXISTS history_limits(task TEXT PRIMARY KEY, last_turn INTEGER)""")


def _version_seven(db):
    db.execute("""CREATE TABLE IF NOT EXISTS schedules(
        id TEXT PRIMARY KEY, scope TEXT NOT NULL, revision INTEGER NOT NULL, state TEXT NOT NULL,
        body TEXT NOT NULL, frequency TEXT NOT NULL, start TEXT NOT NULL, zone TEXT NOT NULL,
        slot INTEGER NOT NULL, due INTEGER)""")
    db.execute('CREATE INDEX IF NOT EXISTS schedules_due ON schedules(scope,state,due)')
    db.execute("""CREATE TABLE IF NOT EXISTS scheduler_heartbeat(
        scope TEXT PRIMARY KEY, beat INTEGER NOT NULL)""")
    db.execute("""CREATE TABLE IF NOT EXISTS reminder_inbox(
        id TEXT PRIMARY KEY, scope TEXT NOT NULL, schedule TEXT NOT NULL, revision INTEGER NOT NULL,
        due INTEGER NOT NULL, created INTEGER NOT NULL, body TEXT NOT NULL, zone TEXT NOT NULL,
        skipped INTEGER NOT NULL, archived INTEGER NOT NULL, UNIQUE(schedule,revision,due))""")
    db.execute('CREATE INDEX IF NOT EXISTS inbox_scope ON reminder_inbox(scope)')


def _version_eight(db):
    db.execute("""CREATE TABLE IF NOT EXISTS attachment_evidence(
        input TEXT PRIMARY KEY, expires REAL NOT NULL, payload TEXT)""")
    db.execute("""CREATE TABLE IF NOT EXISTS media_claims(
        scope TEXT,event TEXT,started REAL,PRIMARY KEY(scope,event))""")


def _version_nine(db):
    db.execute("""CREATE TABLE IF NOT EXISTS owner_bindings(
        root TEXT,channel TEXT,target TEXT UNIQUE,session TEXT,label TEXT,epoch INTEGER DEFAULT 1,
        state TEXT DEFAULT 'off',challenge TEXT,expires REAL,attempts INTEGER DEFAULT 0,
        PRIMARY KEY(root,channel))""")
    db.execute("""CREATE TABLE IF NOT EXISTS memory_grants(
        id TEXT PRIMARY KEY,root TEXT,channel TEXT,epoch INTEGER,memory TEXT,until REAL,
        UNIQUE(root,channel,memory) ON CONFLICT REPLACE)""")
    db.execute("""CREATE TABLE IF NOT EXISTS shared_candidates(
        id TEXT PRIMARY KEY,target TEXT,epoch INTEGER,body TEXT,expires REAL)""")
    db.execute("""CREATE TABLE IF NOT EXISTS shared_replies(
        delivery TEXT,grant_id TEXT,PRIMARY KEY(delivery,grant_id))""")
    db.execute("""CREATE VIEW IF NOT EXISTS active_shares AS
        SELECT g.id,g.root,g.channel,b.target,b.session,g.memory,m.kind,m.topic,m.value,
               min(g.until,coalesce(m.expires,g.until)) AS until
        FROM memory_grants g JOIN owner_bindings b ON b.root=g.root AND b.channel=g.channel
        AND b.epoch=g.epoch JOIN long_term_memory m ON m.scope=g.root AND m.id=g.memory
        WHERE b.state='linked'""")
    db.execute("""CREATE TRIGGER IF NOT EXISTS invalidate_owner AFTER UPDATE OF epoch ON owner_bindings
        BEGIN DELETE FROM memory_grants WHERE root=OLD.root AND channel=OLD.channel;
        DELETE FROM shared_candidates WHERE target=OLD.target; END""")
    for event in ('DELETE', 'UPDATE'):
        db.execute(f"""CREATE TRIGGER IF NOT EXISTS invalidate_grant_{event} AFTER {event} ON long_term_memory
            BEGIN DELETE FROM memory_grants WHERE root=OLD.scope AND memory=OLD.id; END""")
    _shared_reply_trigger(db)


def _shared_reply_trigger(db):
    db.execute("""CREATE TRIGGER IF NOT EXISTS invalidate_shared_reply AFTER DELETE ON memory_grants
        BEGIN UPDATE deliveries SET state='CANCELLED',body='' WHERE state IN ('PENDING','RETRY','SENDING','FAILED')
        AND id IN (SELECT delivery FROM shared_replies WHERE grant_id=OLD.id); END""")


def _version_ten(db):
    db.execute("""CREATE TABLE IF NOT EXISTS governance(
        id INTEGER PRIMARY KEY CHECK(id=1), stopped INTEGER NOT NULL, epoch INTEGER NOT NULL,
        daily INTEGER NOT NULL, zone TEXT)""")
    db.execute('INSERT OR IGNORE INTO governance VALUES(1,0,1,0,NULL)')
    db.execute("""CREATE TABLE IF NOT EXISTS budget_holds(
        id TEXT PRIMARY KEY, root TEXT NOT NULL, purpose TEXT NOT NULL, day TEXT NOT NULL,
        reserved INTEGER NOT NULL, state TEXT NOT NULL, tokens INTEGER NOT NULL, created REAL NOT NULL)""")
    db.execute('CREATE INDEX IF NOT EXISTS holds_day ON budget_holds(day)')
    db.execute('CREATE INDEX IF NOT EXISTS holds_root ON budget_holds(root)')


def _version_eleven(db):
    from diagnostics import install
    install(db)


def _version_twelve(db):
    from diagnostics import observe
    observe(db, retire=True)
    db.execute("""CREATE TRIGGER IF NOT EXISTS trim_events AFTER INSERT ON run_events
        WHEN NEW.seq>250000 AND NEW.seq%1024=0 BEGIN
        DELETE FROM run_events WHERE seq<=NEW.seq-250000; END""")
    db.execute('DROP TRIGGER IF EXISTS invalidate_shared_reply')
    _shared_reply_trigger(db)
    db.execute("""CREATE TABLE IF NOT EXISTS operation_evidence(
        op TEXT PRIMARY KEY, goal INTEGER NOT NULL, path TEXT, digest TEXT)""")
    if 'run_id' not in {row[1] for row in db.execute('PRAGMA table_info(budget_holds)')}:
        db.execute('ALTER TABLE budget_holds ADD COLUMN run_id TEXT')
    db.execute('CREATE INDEX IF NOT EXISTS holds_run ON budget_holds(run_id)')


def _version_thirteen(db):
    db.execute("""CREATE TABLE IF NOT EXISTS local_submissions(
        scope TEXT NOT NULL, session TEXT NOT NULL, request_id TEXT NOT NULL,
        input_id TEXT NOT NULL, mode TEXT NOT NULL, action TEXT NOT NULL,
        PRIMARY KEY(scope, session, request_id))""")


def _version_fourteen(db):
    from run_store import install
    install(db)


def _version_fifteen(db):
    from session_runtime import install
    install(db)


def _version_sixteen(db):
    from run_journal import install
    install(db)


def _version_seventeen(db):
    from recovery import install
    install(db)


def _version_eighteen(db):
    from run_store import install_parallel
    install_parallel(db)


def _version_nineteen(db):
    # Timeline groups attempts for legacy readers. Ownership always comes from the Run.
    db.execute('DROP TRIGGER sync_run_metrics')
    db.execute("""CREATE TRIGGER project_run_metrics
        AFTER UPDATE OF elapsed,iterations,calls,tools,tokens,incomplete,result_key ON runs
        WHEN NEW.parent_run_id IS NULL BEGIN
        UPDATE task_runs SET elapsed=NEW.elapsed,iterations=NEW.iterations,calls=NEW.calls,
            tools=NEW.tools,tokens=NEW.tokens,incomplete=NEW.incomplete,result_key=NEW.result_key
            WHERE id=NEW.id;
        END""")
    # Accept late v1 totals only where no request ledger exists.
    db.execute("""CREATE TRIGGER legacy_token_adjustment AFTER UPDATE OF tokens ON task_runs
        WHEN NEW.tokens IS NOT (SELECT tokens FROM runs WHERE id=NEW.id)
        AND NOT EXISTS (SELECT 1 FROM budget_holds WHERE run_id=NEW.id) BEGIN
        UPDATE runs SET tokens=NEW.tokens WHERE id=NEW.id;
        END""")
    db.execute('ALTER TABLE runs ADD COLUMN timeline_id TEXT')
    db.execute("""UPDATE runs SET timeline_id=coalesce(
        (SELECT task FROM task_runs WHERE id=runs.id),id)""")
    db.execute("""UPDATE runs SET timeline_id=(SELECT p.timeline_id FROM runs p WHERE p.id=runs.parent_run_id)
        WHERE parent_run_id IS NOT NULL""")
    db.execute('CREATE INDEX runs_timeline ON runs(timeline_id)')
    db.execute('CREATE INDEX events_run ON run_events(run_id,seq)')
    db.execute('ALTER TABLE budget_holds ADD COLUMN actor_run_id TEXT')
    db.execute("UPDATE budget_holds SET actor_run_id=run_id WHERE purpose!='branch'")
    db.execute('CREATE INDEX holds_actor ON budget_holds(actor_run_id)')


def _version_twenty(db):
    from session_runtime import install_run_views
    install_run_views(db)


def _version_twenty_one(db):
    # Distinguish a targeted request from an ordinary input routed to the same Run.
    db.execute('ALTER TABLE local_submissions ADD COLUMN expected_run_id TEXT')


def _version_twenty_two(db):
    from session_runtime import install_run_heads
    db.execute('DROP VIEW run_heads_view')
    install_run_heads(db)


def _version_twenty_three(db):
    # Old cursors already refer to physical rows. Reserve virtual v1 mirror
    # positions only after the last pre-upgrade event, even across pruning.
    db.execute("""CREATE INDEX runs_page ON runs(scope,session,
        (status IN ('RUNNING','PAUSING','CANCELLING')) DESC, execution_seq DESC) WHERE archived=0""")
    db.execute('CREATE TABLE v1_event_boundary AS SELECT coalesce('
               "(SELECT seq FROM sqlite_sequence WHERE name='run_events'),0) AS seq")


MIGRATIONS = (_version_one, _version_two, _version_three, _version_four, _version_five, _version_six, _version_seven, _version_eight, _version_nine, _version_ten, _version_eleven, _version_twelve, _version_thirteen, _version_fourteen, _version_fifteen, _version_sixteen, _version_seventeen, _version_eighteen, _version_nineteen, _version_twenty, _version_twenty_one, _version_twenty_two, _version_twenty_three)


def open_database(path, *, events_changed=None):
    db = sqlite3.connect(path)
    try:
        with transaction(db, immediate=True):
            version = db.execute('PRAGMA user_version').fetchone()[0]
            if not 0 <= version <= len(MIGRATIONS):
                raise ValueError(f'无法打开数据库版本 {version}，请检查企鹅版本')
            for index in range(version, len(MIGRATIONS)):
                MIGRATIONS[index](db)
                db.execute(f'PRAGMA user_version = {index + 1}')
            # FTS availability depends on the current SQLite build.
            init_search(db)
            from attachments import cleanup
            cleanup(db)
            from diagnostics import observe, prune
            prune(db)
            observe(db, events_changed=events_changed)
        return db
    except BaseException:
        db.close()
        raise
