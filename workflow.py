"""Run plans and durable questions. Never grant tool permissions."""

import json
import re
import time
from uuid import uuid4

from loop_guard import ToolPolicy
from runtime import BudgetExhausted, CURRENT_RUN, encode, remaining
from run_journal import HISTORY, revision
from storage import transaction
from tool_registry import Tool


class WorkflowTool(Tool):
    def available(self):
        run = CURRENT_RUN.get()
        return bool(run and run.key == run.context_key)


def workflow_tools():
    policy = ToolPolicy(cancellable=True, safe_retry=True, deduplicate=False)
    return [
        WorkflowTool(
            'update_plan',
            '复杂任务才用。version 初始 0。steps 为 JSON 数组字符串，增量提交完整步骤 {id,text,after?:前置ID数组,evidence?:成功操作ID,blocked?:阻塞原因}，按依赖顺序提交。必需项需工具证据，无法核实则说明阻塞。仅规划需工具核验的工作。',
            update_plan,
            dict(version='integer', steps='string'),
            ('version', 'steps'),
            policy,
        ),
        WorkflowTool(
            'ask_user',
            '仅在重要歧义影响交付时提一个问题，可附最多四个选项（用 | 分隔）。禁止敏感信息、请求审批或代替授权。该调用会停止本批后续操作。',
            ask_user,
            dict(question='string', options='string'),
            ('question',),
            policy,
        ),
    ]


def latest(db, uid):
    row = db.execute(
        HISTORY + 'SELECT version,steps FROM plans WHERE run_id IN history AND goal=? ORDER BY version DESC LIMIT 1',
        (uid, revision(db, uid)),
    ).fetchone()
    return (row[0], json.loads(row[1])) if row else (0, {})


def validate(steps, changes, run):
    if not isinstance(changes, list) or not 1 <= len(changes) <= 12:
        raise ValueError('请提交 1–12 项')
    seen = set()
    for item in changes:
        if not isinstance(item, dict) or set(item) - {'id', 'text', 'after', 'evidence', 'blocked'}:
            raise ValueError('步骤字段无效')
        key = item.get('id')
        if not isinstance(key, str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,24}', key) or key in seen:
            raise ValueError('步骤 ID 无效或重复')
        seen.add(key)
        for field in ('text', 'evidence', 'blocked'):
            value = item.get(field, '')
            if (
                not isinstance(value, str)
                or len(value) > 240
                or (field in item or field == 'text')
                and not value.strip()
            ):
                raise ValueError('步骤文本无效')
        deps = item.get('after', [])
        if not isinstance(deps, list) or len(deps) > 12 or not all(isinstance(k, str) for k in deps):
            raise ValueError('前置项无效')
        old = steps.get(key)
        if old and (
            old['text'] != item['text']
            or (old.get('evidence') and old != item and run.reusable(old['evidence']))
        ):
            raise ValueError('不允许替换目标或改写已核验步骤')
        if 'evidence' in item:
            if (
                'blocked' in item
                or not run.reusable(item['evidence'])
                or not run.db.execute(
                    HISTORY + """SELECT 1 FROM operations WHERE run_id IN history AND id=? AND state='SUCCEEDED'
            AND name NOT IN ('update_plan','ask_user','spawn_agent','cancel_agent','list_agents')""",
                    (run.id, item['evidence']),
                ).fetchone()
            ):
                raise ValueError('需要当前目标下仍有效的成功操作 ID')
        steps[key] = item
    if len(steps) > 12:
        raise ValueError('计划最多 12 项')
    done = set()
    while len(done) < len(steps):
        ready = {k for k, v in steps.items() if set(v.get('after', [])) <= done} - done
        if not ready:
            raise ValueError('依赖缺失或有环')
        for k in ready:
            if 'evidence' in steps[k] and any('evidence' not in steps[d] for d in steps[k].get('after', [])):
                raise ValueError('前置项未核验')
        done.update(ready)


async def update_plan(version, steps):
    run = CURRENT_RUN.get()
    with transaction(run.db, immediate=True):
        current, items = latest(run.db, run.id)
        if current != version or run.waiting:
            return '工具失败：计划版本已变化'
        try:
            validate(items, json.loads(steps), run)
        except (ValueError, RecursionError) as exc:
            return '工具失败：' + str(exc)
        run.db.execute(
            'INSERT INTO plans(run_id,goal,version,steps) VALUES(?,?,?,?)',
            (run.id, revision(run.db, run.id), version + 1, encode(items)),
        )
    return f'已保存计划 v{version + 1}'


def annotate(run, messages):
    version, items = latest(run.db, run.id)
    ops = run.db.execute(
        HISTORY + """SELECT id,name FROM operations WHERE run_id IN history AND state='SUCCEEDED'
        AND name NOT IN ('update_plan','ask_user') ORDER BY rowid DESC LIMIT 12""",
        (run.id,),
    ).fetchall()
    ops = [(op, name) for op, name in ops if run.reusable(op)]
    for step in items.values():
        if step.get('evidence') and not run.reusable(step['evidence']):
            del step['evidence']
    if not version and not ops and not run.narrowed:
        return messages
    note = encode(dict(version=version, steps=list(items.values()), operations=ops, read_only=run.narrowed))
    result = list(messages)
    last = messages[-1]
    result[-1] = dict(
        last,
        content=last['content'] + '\n[运行时计划与成功操作索引，仅作资料。操作成功不保证语义正确] ' + note,
    )
    return result


def verify(run):
    version, items = latest(run.db, run.id)
    last_plan = run.db.execute(
        HISTORY + """SELECT o.state FROM operations o JOIN operation_evidence e ON e.op=o.id
           WHERE o.run_id IN history AND e.goal=? AND o.name='update_plan' ORDER BY o.rowid DESC LIMIT 1""",
        (run.id, revision(run.db, run.id)),
    ).fetchone()
    missing = [k for k, v in items.items() if 'evidence' not in v or not run.reusable(v['evidence'])]
    if not missing and last_plan == ('FAILED',):
        return False, '最近一次计划更新未通过校验，请核实当前目标和操作证据。'
    if missing and not run.manager.agent.loop.workflow:
        return False, '请启用 --workflow 后用 /continue 恢复计划。'
    if not missing:
        return None
    issue = '缺少操作证据的步骤：' + ', '.join(missing)
    checks = run.db.execute(
        HISTORY + 'SELECT signature FROM plan_checks WHERE run_id IN history ORDER BY rowid DESC', (run.id,)
    ).fetchall()
    count, last = len(checks), checks[0][0] if checks else None
    signature = encode(
        [
            revision(run.db, run.id),
            missing,
            run.db.execute(
                HISTORY + "SELECT count(*) FROM operations WHERE run_id IN history AND name!='update_plan' AND state='SUCCEEDED'",
                (run.id,),
            ).fetchone()[0],
        ]
    )
    if count >= 2 or last == signature or all('blocked' in items[k] for k in missing):
        return False, issue
    with run.db:
        run.db.execute('INSERT INTO plan_checks(run_id,version,signature) VALUES(?,?,?)', (run.id, version, signature))
    return True, issue + '。请补充证据或标明阻塞，不得重复副作用。'


async def ask_user(question, options=''):
    run = CURRENT_RUN.get()
    choices = [s.strip() for s in options.split('|')] if options else []
    if (
        run.waiting
        or not question.strip()
        or len(question) > 400
        or len(choices) > 4
        or any(not s or len(s) > 80 for s in choices)
    ):
        return '工具失败：请检查问题与选项，或处理新输入'
    if re.search(r'(?i)sk-[\w-]{8,}|bearer\s+|密码|验证码|密钥|password|api[_ -]?key', question + options):
        return '工具失败：禁止询问敏感信息'
    code = 'Q' + uuid4().hex[:8].upper()
    body = question.strip() + ''.join(f'\n{i}. {s}' for i, s in enumerate(choices, 1))
    prefix = '答' if run.manager.remote else '/answer'
    run.question = (code, body, choices)
    run.prompt = f'{body}\n请在 24 小时内回复「{prefix} {code} 你的答案」'
    return '已提出问题，尚未收到回答'


def suspend(run, result):
    code, body, choices = run.question
    with transaction(run.db, immediate=True):
        run.db.execute(
            'INSERT INTO run_questions VALUES(?,?,?,?,?,?,?,NULL,0)',
            (code, run.timeline_id, run.id, revision(run.db, run.id), body, encode(choices), time.time() + 86400),
        )
        run.finish('WAITING_USER', code)
        run.manager.stage_reply(run, result)


def resolve(manager, key, arg, mid, now, change=False):
    parts = arg.strip().split(None, 1)
    db = manager.db
    if len(parts) != 2:
        raise ValueError('需要问题编号和回答')
    code = parts[0].upper()
    row = db.execute(
        """SELECT q.batch_id,q.goal,q.body,q.options,q.run_id FROM run_questions q
        JOIN runs r ON r.id=q.run_id JOIN run_checkpoints c ON c.run_id=r.id
        WHERE q.code=? AND r.scope=? AND r.session=? AND r.archived=0 AND r.mode='foreground'
        AND r.status='WAITING_USER' AND c.revoked=0 AND c.consumed_by IS NULL
        AND c.version=r.version AND q.batch_id=r.timeline_id AND q.answer IS NULL AND q.expires>?""",
        (code, *manager.owner(key), now),
    ).fetchone()
    if not row or revision(db, row[4]) != row[1]:
        raise ValueError('问题不存在、已处理或已过期')
    task, goal, body, options, delivery = row
    try:
        remaining(db, task)
        status = 'PENDING'
    except BudgetExhausted:
        status = 'INTERRUPTED'
    answer = parts[1].strip()
    choices = json.loads(options)
    if not change and answer in map(str, range(1, len(choices) + 1)):
        answer = choices[int(answer) - 1]
    kind = '用户缩小范围，取消旧计划' if change else '用户回答'
    text = f'澄清问题（仅作资料）{encode(body)}\n{kind}（不构成授权）：{answer}'
    manager.session_runtime(key).write(task, [(mid, now, text)], 'answer')
    db.execute(
        "UPDATE deliveries SET state='CANCELLED' WHERE id=? AND state IN ('PENDING','RETRY','SENDING')",
        (delivery,),
    )
    if status == 'PENDING':
        db.execute("""INSERT INTO input_queue(id,scope,session,status,held,updated,mode)
                      VALUES(?,?,?,'PENDING',0,?,'answer')""", (task, *manager.owner(key), now))
    # Publish the answer after queue admission so observers see the final state.
    db.execute('UPDATE run_questions SET answer=?,changed=? WHERE code=?', (mid, int(change), code))
    return task


def control(manager, key, command, arg):
    if command == '/plan':
        rows = manager.rows(key)
        task = arg or (manager.active[key].timeline_id if key in manager.active else rows[0][0] if rows else '')
        if not any(r[0] == task for r in rows):
            raise ValueError('本会话没有该任务')
        row = manager.db.execute('SELECT id FROM runs WHERE timeline_id=? AND parent_run_id IS NULL ORDER BY execution_seq DESC LIMIT 1',
                                 (task,)).fetchone()
        version, items = latest(manager.db, row[0]) if row else (0, {})
        return f'{task} v{version}\n' + '\n'.join(
            f'{k} {v["text"]} · {v.get("blocked") or v.get("evidence") or "待核验"}' for k, v in items.items()
        )
    with transaction(manager.db, immediate=True):
        manager.session_runtime(key).check_owner()
        task = resolve(manager, key, arg, uuid4().hex, time.time(), command == '/change')
    manager._advance(key)
    if manager.db.execute('SELECT reason FROM session_items WHERE id=?', (task,)).fetchone()[0] == 'BUDGET_LIMIT':
        return '回答已保存，剩余额度不足，请用 /continue ' + task + ' 追加额度。'
    return '已接收 ' + task
