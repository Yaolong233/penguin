"""Local, content-free execution timelines. Never serialize an application row or exception."""

from contextvars import ContextVar
import json
from functools import partial
from hashlib import sha256
import os
import sqlite3
import tempfile
import time

from storage import transaction

RUN = ContextVar('diagnostic_run', default=None)
STATES = set(
    """BUFFERED PENDING RUNNING PAUSED PAUSING CANCELLING COMPLETED CANCELLED INTERRUPTED FAILED
WAITING_USER PREPARING THINKING EXECUTING_TOOL WAITING_APPROVAL WAITING_AGENTS POLLING COMPACTING FINALIZING
SUCCEEDED SKIPPED UNKNOWN WAITING APPROVED REJECTED EXPIRED OVERSIZE SUPERSEDED BLOCKED INVALID AUTO DENIED
UNAVAILABLE STALE TIMEOUT SENDING RETRY ACKED HELD MEASURED ESTIMATED ERROR CHANGED CHECKED SELECTED
BEFORE AFTER NORMAL EMERGENCY_STOP USER_STOP USER_PAUSE MODEL_ERROR TOOL_ERROR CHILD_ERROR SYSTEM_SHUTDOWN
MISSING_EVIDENCE PROCESS_CRASH BUDGET_LIMIT ITERATION_LIMIT TOOL_LIMIT TOKEN_LIMIT TIME_LIMIT CONTEXT_LIMIT LOOP_GUARD POLL_TIMEOUT BUDGET_EXHAUSTED CHILD_TIMEOUT""".split()
)
TOOLS = set(
    """read_file search_text find_files create_file edit_file restore_file recall_history recall_tool_result
run_command web_fetch web_search load_skill update_plan ask_user spawn_agent list_agents wait_agent cancel_agent
manage_reminder list_reminders""".split()
)
PURPOSES = {'main', 'branch', 'summary', 'extract', 'consolidate', 'final'}
KINDS = {
    'task',  # historical rows
    'input',
    'phase',
    'run',
    'child',
    'tool',
    'approval',
    'delivery',
    'branch',
    'model',
    'plan',
    'verification',
    'context',
    'compression',
}
IDS = ('run_id', 'op_id', 'delivery_id', 'request_id', 'branch_id')


def model_label(model):
    from provider import chat

    if isinstance(model, partial):
        name = model.keywords.get('model')
        model = model.func
    else:
        name = None
    if model is not chat:
        return 'injected'
    name = name or os.getenv('ASSISTANT_MODEL', '')
    if name in ('deepseek-flash', 'deepseek-pro', 'deepseek-chat', 'deepseek-reasoner'):
        return name
    return 'model-' + sha256(name.encode()).hexdigest()[:10]


def install(db):
    if 'model_label' not in {row[1] for row in db.execute('PRAGMA table_info(budget_holds)')}:
        db.execute("ALTER TABLE budget_holds ADD COLUMN model_label TEXT NOT NULL DEFAULT 'legacy'")
    db.execute("""CREATE TABLE IF NOT EXISTS run_events(
        seq INTEGER PRIMARY KEY AUTOINCREMENT, root TEXT NOT NULL,
        stamp REAL NOT NULL DEFAULT ((julianday('now')-2440587.5)*86400),
        kind TEXT NOT NULL, state TEXT NOT NULL, component TEXT,
        run_id TEXT, op_id TEXT, delivery_id TEXT, request_id TEXT, branch_id TEXT,
        amount INTEGER, elapsed_ms INTEGER)""")
    db.execute('CREATE INDEX IF NOT EXISTS events_root ON run_events(root,seq)')
    db.execute('CREATE INDEX IF NOT EXISTS events_stamp ON run_events(stamp)')


def observe(db, *, retire=False, events_changed=None):
    # Only Penguin connections need native callbacks. Never persist a trigger
    # that would require a Python function in other SQLite clients.
    columns = 'root,kind,state,component,run_id,op_id,delivery_id,request_id,branch_id,amount,elapsed_ms'
    insert = f"INSERT INTO run_events({columns}) VALUES({','.join('?' for _ in columns.split(','))})"

    def emit(*values):
        try:
            db.execute(insert, values)
            # Wake readers only. They read committed rows after this synchronous
            # transaction returns to the event loop, even if it rolls back.
            if events_changed:
                events_changed()
        except sqlite3.IntegrityError:
            # An optional event was rejected. Never swallow a transaction rollback.
            if not db.in_transaction:
                raise

    if not retire:
        db.create_function('penguin_event', len(columns.split(',')), emit)

    def watch(table, kind, root, state, *, column=None, component='NULL', **fields):
        action = 'INSERT' if not column else 'UPDATE OF ' + column
        condition = '' if not column else f'WHEN NEW.{column} IS NOT OLD.{column}'
        if table == 'input_queue':
            # Answer admission and withdrawal already publish the affected Run.
            condition = (condition + ' AND ' if condition else 'WHEN ') + "NEW.mode!='answer'"
        if table == 'runs':
            predicate = 'NEW.parent_run_id IS NOT NULL' if kind == 'child' else 'NEW.parent_run_id IS NULL'
            condition = (condition + ' AND ' if condition else 'WHEN ') + predicate
        allowed = ','.join(repr(x) for x in sorted(STATES))
        values = dict(
            root=root,
            kind=repr(kind),
            state=f"CASE WHEN {state} IN ({allowed}) THEN {state} ELSE 'UNKNOWN' END",
            component=component,
            **fields,
        )
        name = f"event_{table}_{column or 'insert'}"
        if kind == 'child':
            name += '_child'
        if retire:
            db.execute(f'DROP TRIGGER IF EXISTS main.{name}')
            return
        args = ','.join(values.get(key, 'NULL') for key in columns.split(','))
        db.execute(f"""CREATE TEMP TRIGGER {name}
            AFTER {action} ON main.{table} {condition} BEGIN
            SELECT penguin_event({args}); END""")

    if not retire:
        watch('input_queue', 'input', 'NEW.id', 'NEW.status')
        watch('input_queue', 'input', 'NEW.id', 'NEW.status', column='status')
        # These changes affect the public head without rewriting the historical Run.
        for table, field, condition in (
            ('run_checkpoints', 'revoked', 'NEW.revoked=1 AND OLD.revoked=0 AND NEW.consumed_by IS NULL'),
            ('run_questions', 'answer', 'OLD.answer IS NULL AND NEW.answer IS NOT NULL'),
        ):
            db.execute(f"""CREATE TEMP TRIGGER event_{table}_{field} AFTER UPDATE OF {field} ON main.{table}
                WHEN {condition} BEGIN
                SELECT penguin_event(id,'run',status,NULL,run_id,NULL,NULL,NULL,NULL,NULL,NULL)
                FROM run_heads_view WHERE run_id=NEW.run_id;
                END""")
    names = ','.join(repr(x) for x in sorted(TOOLS))
    tool = f"CASE WHEN NEW.name IN ({names}) THEN NEW.name ELSE 'external' END"
    for update in (False, True):
        col = 'state' if update else None
        if retire:
            watch('tasks', 'task', 'NEW.id', 'NEW.status', column='status' if update else None)
        watch(
            'task_ops' if retire else 'operations',
            'tool',
            '(SELECT timeline_id FROM runs WHERE id=NEW.run_id)',
            'NEW.state',
            column=col,
            run_id='NEW.run_id',
            op_id='NEW.id',
            component=tool,
        )
        watch(
            'tool_decisions',
            'approval',
            '(SELECT r.timeline_id FROM operations o JOIN runs r ON r.id=o.run_id WHERE o.id=NEW.op)',
            'NEW.decision',
            column='decision' if update else None,
            op_id='NEW.op',
            run_id='(SELECT run_id FROM operations WHERE id=NEW.op)',
        )
        watch(
            'deliveries',
            'delivery',
            'NEW.task',
            'NEW.state',
            column=col,
            delivery_id='NEW.id',
            amount='NEW.attempts',
            run_id='(SELECT id FROM runs WHERE id=NEW.id AND timeline_id=NEW.task)',
        )
        watch(
            'delegations',
            'branch',
            '(SELECT timeline_id FROM runs WHERE id=NEW.parent)',
            'NEW.state',
            column=col,
            branch_id='NEW.id',
            op_id='NEW.op',
            run_id='NEW.parent',
        )
    if retire:
        for name in ('tasks_phase', 'task_runs_insert', 'task_runs_reason'):
            db.execute(f'DROP TRIGGER IF EXISTS main.event_{name}')
    else:
        for column in (None, 'status'):
            watch('runs', 'child', 'NEW.timeline_id', 'NEW.status', column=column,
                  run_id='NEW.id', branch_id='NEW.branch_id')
        watch('runs', 'phase', 'NEW.timeline_id', 'NEW.phase', column='phase', run_id='NEW.id')
        watch('runs', 'run', 'NEW.timeline_id', 'NEW.status', run_id='NEW.id')
        watch('runs', 'run', 'NEW.timeline_id', 'NEW.status', column='status', run_id='NEW.id')
    watch('plans', 'plan', '(SELECT timeline_id FROM runs WHERE id=NEW.run_id)', "'CHANGED'", run_id='NEW.run_id', amount='NEW.version')
    watch('plan_checks', 'verification', '(SELECT timeline_id FROM runs WHERE id=NEW.run_id)', "'CHECKED'", run_id='NEW.run_id', amount='NEW.version')


def prune(db):
    # Bound retention independently of operations, decisions and token accounting.
    db.execute('DELETE FROM run_events WHERE stamp<?', (time.time() - 14 * 86400,))
    db.execute("""DELETE FROM run_events WHERE seq <=
        (SELECT seq FROM run_events ORDER BY seq DESC LIMIT 1 OFFSET 250000)""")


def model(db, uid, state, tokens, elapsed=None):
    # Settlement may arrive after the originating context has gone away.
    row = db.execute("""SELECT r.timeline_id,r.id,r.branch_id,h.purpose
        FROM budget_holds h JOIN runs r ON r.id=coalesce(h.actor_run_id,h.run_id)
        WHERE h.id=?""", (uid,)).fetchone()
    if not row:
        return
    timeline, actor, branch, purpose = row
    db.execute("SELECT penguin_event(?,'model',?,?,?,NULL,NULL,?,?,?,?)",
               (timeline, state if state in STATES else 'UNKNOWN',
                purpose if purpose in PURPOSES else 'external', actor, uid, branch, tokens, elapsed))


def compression(db, before, after):
    if RUN.get():
        with transaction(db):
            for state, amount in [('BEFORE', before), ('AFTER', after)]:
                db.execute(
                    """SELECT penguin_event(timeline_id,'compression',?,NULL,id,NULL,NULL,NULL,NULL,?,NULL)
                       FROM runs WHERE id=?""", (state, amount, RUN.get())
                )


def context(run, count):
    with transaction(run.db):
        run.db.execute(
            "SELECT penguin_event(timeline_id,'context','SELECTED',NULL,id,NULL,NULL,NULL,NULL,?,NULL) "
            "FROM runs WHERE id=?", (count, run.id),
        )


def snapshot(manager, key, task):
    db = manager.db
    with transaction(db):
        record = db.execute("""SELECT timeline_id,status FROM runs WHERE scope=? AND session=?
                               AND id=? AND archived=0""", (*manager.owner(key), task)).fetchone()
        uid = task if record else None
        if record:
            task = record[0]
        row = (record[1],) if record else db.execute(
            """SELECT status FROM session_items WHERE id=? AND scope=? AND session=?
            AND kind IN ('foreground','background')""",
            (task, *manager.owner(key)),
        ).fetchone()
        if not row:
            raise ValueError('本会话没有该任务')
        pending = db.execute(
            """SELECT id FROM deliveries WHERE task=? AND scope=? AND session=? AND (? IS NULL OR id=?)
            AND state IN ('RETRY','PENDING')""",
            (task, *manager.owner(key), uid, uid),
        ).fetchall()
        events = []
        aliases = {field: {} for field in IDS}
        for _seq, stamp, kind, state, component, *rest in db.execute(
            """SELECT seq,stamp,kind,state,component,
                run_id,op_id,delivery_id,request_id,branch_id,amount,elapsed_ms
                FROM run_events WHERE root=? AND (? IS NULL OR run_id=? OR run_id IN
                    (SELECT id FROM runs WHERE parent_run_id=?)) ORDER BY seq""",
            (task, uid, uid, uid),
        ):
            if kind not in KINDS:
                continue
            event = dict(
                seq=len(events) + 1, stamp=stamp, type=kind, status=state if state in STATES else 'UNKNOWN'
            )
            if component:
                event['component'] = component if component in TOOLS | PURPOSES else 'external'
            for field, value in zip(IDS, rest[:-2], strict=True):
                if value:
                    mapping = aliases[field]
                    event[field] = mapping.setdefault(value, len(mapping) + 1)
            for field, value in zip(('amount', 'elapsed_ms'), rest[-2:], strict=True):
                if type(value) is int:
                    event[field] = value
            events.append(event)
        return row[0] if row[0] in STATES else 'UNKNOWN', pending, events


def export(status, events):
    # IDs are already task-local aliases. Replace absolute times with offsets.
    data = dict(schema=1, status=status, events=[])
    for event in events:
        item = event.copy()
        item['offset_ms'] = round((item.pop('stamp') - events[0]['stamp']) * 1000)
        data['events'].append(item)
    fd, path = tempfile.mkstemp(prefix='penguin-trace-', suffix='.json')
    try:
        with os.fdopen(fd, 'w', encoding='utf8') as out:
            json.dump(data, out, indent=2, allow_nan=False)
    except BaseException:
        os.unlink(path)
        raise
    return '已导出脱敏时间线 ' + path


def timing(events):
    duration = round((events[-1]['stamp'] - events[0]['stamp']) * 1000)
    waits = {}
    elapsed = {}
    peak = 0
    for e in events:
        kind, state = e['type'], e['status']
        if kind == 'model':
            elapsed['模型累计'] = elapsed.get('模型累计', 0) + e.get('elapsed_ms', 0)
            continue
        if kind in ('run', 'input'):
            kind = 'task'  # one wait interval across input admission and Run start
        if kind not in ('approval', 'delivery', 'task', 'branch'):
            continue
        key = (kind, e.get('op_id'), e.get('delivery_id'), e.get('branch_id'))
        if key in waits:
            label, start = waits.pop(key)
            elapsed[label] = elapsed.get(label, 0) + max(0, round((e['stamp'] - start) * 1000))
        label = {
            ('approval', 'WAITING'): '审批等待',
            ('delivery', 'RETRY'): '重试等待',
            ('task', 'PENDING'): '排队',
            ('task', 'WAITING_USER'): '用户等待',
            ('branch', 'RUNNING'): '分支累计',
        }.get((kind, state))
        if label:
            waits[key] = (label, e['stamp'])
            peak = max(peak, sum(k[0] == 'branch' for k in waits))
    return ' · '.join(
        [
            f'事件跨度 {duration} ms',
            *(f'{k} {v} ms' for k, v in elapsed.items()),
            f'并行分支峰值 {peak}（重叠耗时不相加）',
        ]
    )


def trace(manager, key, arg):
    parts = arg.split()
    if len(parts) not in (1, 2) or len(parts) == 2 and parts[1] not in ('--export', '--timing'):
        raise ValueError('用法 /trace 任务ID [--timing 或 --export]')
    status, pending, events = snapshot(manager, key, parts[0])
    if not events:
        return f'任务 {status} · 无可用追踪记录（旧任务或记录已清理）'
    if parts[1:] == ['--export']:
        return export(status, events)
    lines = [f'任务 {status} · {len(events)} 条事件']
    if parts[1:] == ['--timing']:
        lines.append(timing(events))
    for e in events:
        stamp = time.strftime('%H:%M:%S', time.localtime(e['stamp']))
        ids = ' '.join(f'{k[:-3]}#{e[k]}' for k in IDS if k in e)
        detail = e.get('component', '')
        if 'amount' in e:
            unit = {
                'model': 'Token',
                'delivery': '次尝试',
                'context': '条记忆',
                'compression': '预计 Token',
            }.get(e['type'], '版本')
            detail += f' {e["amount"]} {unit}'
        if 'elapsed_ms' in e:
            detail += f' {e["elapsed_ms"]} ms'
        lines.append(f'{e["seq"]} {stamp} {e["type"]} {e["status"]} {ids} {detail}'.rstrip())
    lines.extend(f'回复待投递，可用 /retry {mid} 仅补发回复' for (mid,) in pending)
    return '\n'.join(lines)


def today(db):
    from governance import day, policy

    date = day(policy(db)[3])
    lines = [f'{date} · 本机模型请求（按用途）']
    for label_id, purpose, state, n, tokens in db.execute(
        """SELECT model_label,purpose,state,count(*),sum(tokens)
        FROM budget_holds WHERE day=? GROUP BY model_label,purpose,state ORDER BY model_label,purpose,state""",
        (date,),
    ):
        label = {'MEASURED': '实测', 'ESTIMATED': '估算', 'HELD': '在途或未知预留'}.get(state, '未知')
        lines.append(
            f'{label_id} · {purpose if purpose in PURPOSES else "external"} · {n} 次 · {label} {tokens} Token'
        )
    return '\n'.join(lines) if len(lines) > 1 else '今日暂无模型请求'
