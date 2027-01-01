"""Translate user commands and render execution status. RunManager owns lifecycle changes."""
import time

import approvals
import recovery
import run_store
from agent import CLI
from memory import COMMANDS as MEMORY_COMMANDS
from runtime import LIVE, usage


def status(manager, key, target='', *, background=False):
    rows = manager.rows(key, 'background' if background else 'foreground')
    if target:
        rows = [row for row in rows if row[0] == target]
        if not rows:
            raise ValueError('本会话没有该任务')
    rows.sort(key=lambda row: row[1] not in LIVE)
    lines = []
    for row in rows:
        if not background and row[1] in ('COMPLETED', 'CANCELLED') and lines:
            continue
        lines.extend(_status_lines(manager, key, row, background, target))
    return '\n'.join(lines) or '当前会话没有任务。'


def _status_lines(manager, key, row, background, target):
    task, status, phase, reason, held, *_ = row
    lines = []
    first = manager.db.execute(
        'SELECT text FROM inputs WHERE batch_id=? ORDER BY rowid LIMIT 1', (task,)
    ).fetchone()
    goal = first[0] if first else ''
    it, tools, tokens, elapsed, incomplete = usage(manager.db, task)
    run = manager._background_worker(task) if background else manager.active.get(key)
    if run and task == run.timeline_id:
        elapsed += max(
            0,
            time.monotonic()
            - run.started
            - manager.db.execute('SELECT elapsed FROM runs WHERE id=?', (run.id,)).fetchone()[0],
        )
    desc = '队列暂停' if held and status == 'PENDING' else reason or phase or ''
    latest = recovery.latest(manager.db, task)
    display = latest[0] if background and latest else task
    attempt = f' · Run {latest[0]}' if latest and not background else ''
    lines.append(
        f'{display} {status} {desc}{attempt} · {it} 轮 · 工具 {tools} 次 · '
        f'Token {tokens}{"（不完整）" if incomplete else ""} · {elapsed:.1f}s · {goal[:60]}'
    )
    if status == 'FAILED' and latest:
        lines.append(f'  失败后可手动重试：/retry-run {latest[0]}')
    if status == 'WAITING_USER':
        body, expires = manager.db.execute('SELECT body,expires FROM run_questions WHERE code=?',
                                        (reason,)).fetchone()
        lines.append(body + ('（已过期）' if expires <= time.time() else ''))
    for uid, state, calls, spent in manager.db.execute(
        'SELECT id,state,calls,tokens FROM delegations WHERE parent=? ORDER BY rowid',
        (latest[0] if latest else None,)
    ):
        lines.append(f'  子助手 {uid} {state} · 模型 {calls} 次 · Token {spent}')
    if target:
        lines.extend(
            f'  {name} {state} · {count} 次'
            for name, state, count in manager.db.execute(
                """SELECT name,state,count(*) FROM operations WHERE run_id IN (SELECT id FROM runs WHERE timeline_id=?)
                         GROUP BY name,state""",
                (task,),
            )
        )
    if background and not target:
        return lines
    for op, name, state in manager.db.execute(
        """SELECT id,name,state FROM operations WHERE run_id IN (SELECT id FROM runs WHERE timeline_id=?)
            AND state IN ('UNKNOWN','RUNNING')""",
        (task,),
    ):
        lines.append(f'  {name} {state} {op}')
    return lines


def control(manager, key, command, arg):
    if command in ('/status', '/result', '/plan') and arg:
        record = run_store.get(manager.db, manager.owner(key), arg)
        if record and record.parent_run_id is None:
            if command == '/result':
                return _job_control(manager, key, command, arg, run_store.background(manager.db, manager.owner(key), arg))
            arg, _, _ = manager._run_target(key, arg)
    if command in ('/trace', '/usage', '/capabilities'):
        return _diagnostic(manager, key, command, arg)
    if command in ('/plan', '/answer', '/change') and key[0] == CLI:
        import workflow
        return workflow.control(manager, key, command, arg)
    if command in MEMORY_COMMANDS:
        if key[0] != CLI or not manager.agent.memory:
            raise ValueError('当前来源未启用长期记忆')
        return manager.agent.memory.command(key[1], command, arg)
    if command in ('/approvals', '/approve', '/deny', '/audit'):
        return approvals.control(manager, key, command, arg)
    return _execution(manager, key, command, arg)


def _diagnostic(manager, key, command, arg):
    if key[0] != CLI or manager.remote:
        raise PermissionError('诊断仅限本机终端')
    import diagnostics
    if command == '/trace':
        return diagnostics.trace(manager, key, arg)
    if command == '/capabilities':
        return manager.agent.loop.execute.describe(arg)
    if arg != 'today':
        raise ValueError('用法 /usage today')
    return diagnostics.today(manager.db)


def _execution(manager, key, command, arg):
    if command == '/retry-run':
        if key[0] != CLI or manager.remote:
            raise PermissionError('重试执行仅限本机')
        return '重新执行 ' + manager.continue_run(key, arg, retry=True)
    if command in ('/pause', '/stop') and manager.db.execute('SELECT 1 FROM runs WHERE id=?', (arg,)).fetchone():
        manager.stop_run(key, arg, pause=command == '/pause')
        return '已提交执行控制请求。'
    if command == '/bg':
        return manager.background(key, arg)
    if command == '/jobs':
        return manager.status(key, background=True)
    job = manager._job(key, arg) if arg and command in ('/status', '/result', '/pause', '/stop') else None
    if job or command in ('/result', '/status'):
        return _job_control(manager, key, command, arg, job)
    return _foreground_control(manager, key, command, arg)


def _foreground_control(manager, key, command, arg):
    run = manager.active.get(key)
    if command == '/cancel-agent':
        if key[0] != CLI or not run or not run.team or not arg:
            raise ValueError('请在前台协作时使用 /cancel-agent 子助手ID')
        return run.team.cancel(arg)
    if command == '/continue':
        return manager.resume(key, arg)
    if command in ('/stop', '/pause', '/queue') and not (command == '/queue' and not arg):
        manager._check_owner(key)
    if command == '/queue':
        return _queue(manager, key, arg)
    if command == '/steer':
        if not run or not run.accepting:
            raise ValueError('没有可补充的任务')
        return manager.submit(key, arg, mode='steer')
    if command not in ('/stop', '/pause'):
        raise ValueError('未知控制命令')
    outcome = manager._interrupt(key, command == '/pause', arg, run)
    return {
        'cancelled': '已取消 ' + arg,
        'all': '已处理本会话的前台队列和后台任务。',
        'idle': '当前没有前台任务，已处理队列。',
        'cancelling': '正在取消并清理。',
        'pausing': '正在暂停并保存进度。',
    }[outcome]


def _queue(manager, key, arg):
    if arg == 'resume':
        manager.hold(key, False)
        manager._advance(key)
        return '队列已恢复。'
    if arg == 'clear':
        manager._cancel_saved(key, None, pending_only=True)
        return '已清空队列。'
    if not arg:
        return (
            '\n'.join(f'{r[0]} {"暂停" if r[4] else "等待"}' for r in manager.pending(key)) or '队列为空。'
        )
    return manager.submit(key, arg, mode='queue')


def _job_control(manager, key, command, arg, job):
    if command == '/result':
        if not job:
            raise ValueError('请用 /jobs 查看本会话的后台任务 ID')
        if job[0] == 'COMPLETED':
            return job[1]
        return f'当前状态 {job[0]}' + (
            f'，上次执行的部分结果如下。\n{job[1]}' if job[1] else '，尚无结果。'
        )
    if command == '/status':
        return manager.status(key, arg, background=bool(job))
    if manager._interrupt_job(key, arg, command == '/pause'):
        return f'后台任务 {arg} 正在处理请求。'
    return '已取消 ' + arg
