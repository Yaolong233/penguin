"""One foreground run per session. Control messages bypass the execution lock."""

import governance
import run_store
import recovery
import approvals
import logging
import sqlite3
from channel_io import Inbox, Outbox
import asyncio
from dataclasses import asdict, dataclass
import os
import re
import time
from uuid import uuid4

from agent import AgentRequest, MessageSource, CLI
from memory import COMMANDS as MEMORY_COMMANDS
from storage import transaction
from session_runtime import SessionRuntime, Submission, SubmissionConflict
from runtime import (
    Run,
    encode,
    recover,
    remaining,
    usage,
    policy_for,
    RESUMABLE,
    LIVE,
    CURRENT_RUN,
)


@dataclass(frozen=True)
class Channel:
    mode: str = 'steer'
    quiet: float = 0
    maximum: float = 0


CHANNELS = {
    'cli': Channel('interrupt'),
    'wechat': Channel('steer', 2, 8),
    'qq': Channel('steer', 2, 8),
    'feishu': Channel('steer', 1.5, 6),
    'cron': Channel('queue'),
    'background': Channel('queue'),
}


# Only match whole user messages. Quoted terms, questions and tool output are data.
CONTROL_PHRASES = {
    '/pause': {'暂停', '暂停一下', '先暂停', '先暂停一下', '先停一下', '暂停当前任务'},
    '/stop': {'取消任务', '取消当前任务', '停止当前任务', '终止当前任务'},
    '/continue': {'继续任务', '继续刚才的任务', '恢复任务', '恢复刚才的任务'},
    '/status': {'任务状态', '查看任务状态', '任务进度', '查看任务进度', '进度怎么样', '做到哪了'},
}


MAX_BACKGROUND = 2


class TaskManager:
    def __init__(self, agent, notify, channels=None, *, on_result=None, remote=False, grants=None, auto_deliver=True):
        self.on_result = on_result
        self.auto_deliver = auto_deliver
        self.agent, self._notify = agent, notify
        self.remote = remote
        self.grants = grants or {}
        self.sessions = agent.sessions
        self.db = self.sessions.db
        self.channels = {**CHANNELS, **(channels or {})}
        self.active = {}
        self.jobs = {}
        self.closing = False
        self.seen = set()
        self.inbox = Inbox(self)
        self.outbox = Outbox(self.db)

    def notify(self, key, text):
        try:
            return self._notify(key, text) is not False
        except Exception as exc:
            logging.warning('通知失败 (%s)', type(exc).__name__)
            return False

    def channel(self, key):
        return self.channels.get(key[0].channel, Channel())

    def stage_reply(self, run, result):
        if self.remote:
            body = result if isinstance(result, str) else result.text
        else:
            background = run.context_key != run.key
            label = f'[{run.key[1]} · {"后台 " + run.id if background else run.task}]'
            body = f'{label} {self._result_message(run, result.text, result.stop_reason, background)}'
        self.outbox.stage(run, body)

    def _notify_result(self, run, result, label, background):
        if self.remote:
            return
        if result.stop_reason in ('cancelled', 'error'):
            self.notify(
                run.key,
                f'{label} {self._result_message(run, result.content, result.stop_reason, background)}',
            )
            return
        if self.auto_deliver:
            self.retry_local(run.key, run.id)

    def retry_local(self, key, delivery):
        if self.remote:
            raise ValueError('外部渠道需要平台回执')
        return self.outbox.local(self.owner(key), delivery, lambda body: self.notify(key, body))

    def key(self, source, session=None):
        return source, self.sessions.resolve(source, session)

    def owner(self, key):
        return self.sessions.scope(key[0]), key[1]

    def session_runtime(self, key):
        return SessionRuntime(self, key)

    def rows(self, key, kind='foreground'):
        return self.db.execute(
            """SELECT id,status,phase,reason,held,updated,retries FROM session_items
            WHERE scope=? AND session=? AND kind=? ORDER BY updated DESC,id""",
            (*self.owner(key), kind),
        ).fetchall()

    def pending(self, key):
        return self.session_runtime(key).pending()

    def hold(self, key, value, *, startup=False):
        return self.session_runtime(key).hold(value, startup=startup)

    def _check_owner(self, key):
        self.session_runtime(key).check_owner()

    def _insert(self, key, parts, held, kind='foreground'):
        if kind == 'foreground':
            return self.session_runtime(key).enqueue(parts, held)
        task = uuid4().hex[:12]
        self._legacy_row(key, task, held, kind)
        self.session_runtime(key).write(task, parts, kind)
        return task

    def _legacy_row(self, key, task, held, kind):
        self.db.execute(
            """INSERT INTO tasks(id,scope,session,status,limits_json,updated,held,kind)
            VALUES(?,?,?,'PENDING',?,?,?,?)""",
            (
                task,
                *self.owner(key),
                encode(asdict(self.agent.loop.limits)),
                time.time(),
                int(held),
                kind,
            ),
        )

    def user_text(self, key, text, *, online=True, message_id=None):
        """Interpret direct user input before channel buffering or model dispatch."""
        remember = re.fullmatch(r'(?:请|帮我)?记住[：:,，]\s*(.+)', text.strip())
        if key[0] == CLI and remember:
            return self.control(key, '/remember', remember[1])
        phrase = text.strip().rstrip('。！!').removeprefix('请').strip()
        command = next((cmd for cmd, phrases in CONTROL_PHRASES.items() if phrase in phrases), None)
        if phrase.rstrip('？?') in CONTROL_PHRASES['/status']:
            command = '/status'
        if phrase == '继续':
            if key in self.active:
                return '当前任务仍在处理，输入 /status 查看进度。'
            # An older paused task must not hijack a follow-up to a newer answer.
            latest = self.db.execute(
                """SELECT status FROM session_items WHERE scope=? AND session=? AND kind='foreground'
                   ORDER BY updated DESC, id LIMIT 1""",
                self.owner(key),
            ).fetchone()
            if latest and latest[0] in RESUMABLE:
                command = '/continue'
        if command:
            return self._spoken_control(key, command, online)
        if not online:
            return '自然语言问答需要 --online。离线演示请用 --demo。'
        return self.submit(key, text, message_id=message_id)

    def _spoken_control(self, key, command, online):
        if command == '/continue' and not online:
            return '恢复任务需要 --online。'
        if (
            command in ('/pause', '/stop')
            and key not in self.active
            and key not in self.inbox.timers
        ):
            return '当前没有正在执行的任务。可用 /status 查看已保存的任务。'
        if command == '/continue' and key in self.active:
            return '当前任务仍在处理，输入 /status 查看进度。'
        return self.control(key, command)

    def _check_submission(self, text):
        governance.require_active(self.db)
        if self.closing or not text.strip():
            raise ValueError('任务入口已关闭或内容为空')

    def submit(self, key, text, *, mode=None, message_id=None):
        self._check_submission(text)
        channel = self.channel(key)
        if key[0] != CLI:
            receipt = self.inbox.accept(
                key, uuid4().hex if message_id is None else message_id, text, channel, mode
            )
            return '已接收 ' + receipt.input_id
        part = (message_id or uuid4().hex, time.time(), text)
        if mode is None and channel.quiet:
            runtime = self.session_runtime(key)
            with transaction(self.db, immediate=True):
                runtime.check_owner()
                due = runtime.buffer(part, channel, mode)
            self.inbox.schedule(key, due)
            return '已接收'
        return self.session_runtime(key).route([part], mode or channel.mode).describe()

    def flush(self, key):
        return self.inbox.flush(key)

    def submit_local(self, key, text, mode, request_id=None):
        """Explicit local tasks bypass terminal phrase recognition and debounce."""
        if self.remote or key[0] != CLI:
            raise PermissionError('仅支持本地任务')
        self._check_submission(text)
        if mode not in ('queue', 'steer', 'interrupt'):
            raise ValueError('提交方式无效')
        return self.session_runtime(key).route([(uuid4().hex, time.time(), text)], mode,
                                               request_id, strict=True)

    def _advance(self, key):
        self.session_runtime(key).advance()

    def _claim_foreground(self, key, batch):
        if self.db.execute('SELECT 1 FROM tasks WHERE id=?', (batch,)).fetchone():
            # Pre-upgrade queue or an answered clarification with previous attempts.
            limits, stored = remaining(self.db, batch)
            run = Run(self, key, batch, limits)
            self._claim(run, stored, False)
        else:
            run = Run(self, key, batch, self.agent.loop.limits)
            started = self._start_record(run)
            self._legacy_row(key, batch, False, 'foreground')
            self._claim(run, asdict(run.limits), False, started=started)
        return run

    def _check_slot(self):
        if self.closing or len(self.jobs) >= MAX_BACKGROUND:
            raise ValueError('后台任务入口已关闭或并发已满，请稍后再试。')

    def background(self, key, text):
        return '已启动后台执行 ' + self.start_background(key, text)

    def start_background(self, key, text):
        governance.require_active(self.db)
        if not text.strip():
            raise ValueError('请用 /bg 任务内容')
        self._check_slot()
        with transaction(self.db, immediate=True):
            run = Run(self, key, uuid4().hex[:12], self.agent.loop.limits)
            started = self._start_record(run, background=True)
            self._legacy_row(key, run.task, False, 'background')
            self.session_runtime(key).write(run.task, [(uuid4().hex, time.time(), text)],
                                            'background', run.id)
            self._claim(run, asdict(run.limits), False, background=True, started=started)
        self._launch(run, True)
        return run.id

    def _background_worker(self, task):
        latest = recovery.latest(self.db, task)
        return self.jobs.get(latest[0]) if latest else None

    def _job(self, key, task):
        return self.db.execute(
            """SELECT status,answer FROM tasks WHERE scope=? AND session=?
               AND kind='background' AND id=?""",
            (*self.owner(key), task),
        ).fetchone()

    def _start(self, key, task, extra=None, automatic=False, *, background=False, expected=None, retry=False):
        if not background and key in self.active:
            raise ValueError('本会话已有前台任务')
        if background:
            self._check_slot()
        with transaction(self.db, immediate=True):
            if not background:
                self._check_owner(key)
            if expected and recovery.latest(self.db, task) != expected:
                raise ValueError('执行已变化，请刷新状态')
            limits, stored = remaining(self.db, task, extra)
            run = Run(self, key, task, limits)
            self._claim(run, stored, automatic, background=background, retry=retry)
        self._launch(run, background)
        return run.id

    def _start_record(self, run, *, background=False, previous=None, retry=False):
        started = time.time()
        owner = self.owner(run.key)
        run_store.start(self.db, owner, run.id, started=started, pid=os.getpid(),
                        mode='background' if background else 'foreground',
                        limits=asdict(run.limits), resumed_from=None if retry else previous,
                        retry_of=previous if retry else None)
        self.db.execute("""UPDATE inputs SET run_id=? WHERE batch_id=? AND run_id IS NULL
                           AND mode IS NOT NULL AND scope=? AND session=?""",
                        (run.id, run.task, *owner))
        if background:
            # Only explicit continuations inherit a private conversation.
            context = run.id
            if previous:
                context, = self.db.execute('SELECT context_id FROM background_runs WHERE run_id=?',
                                           (previous,)).fetchone()
            elif self._job(run.key, run.task):  # pre-v18 queued item
                context = run.task
            self.db.execute('INSERT INTO background_runs(run_id,context_id) VALUES(?,?)', (run.id, context))
            source = MessageSource('background', run.key[0].user_id, context)
            self.db.execute("INSERT OR IGNORE INTO sessions(scope,name,active) VALUES(?,'main',1)",
                            (self.sessions.scope(source),))
            run.context_key = source, 'main'
        return started

    def _claim(self, run, stored, automatic, *, background=False, started=None, retry=False):
        governance.require_active(self.db, run.epoch)
        task, key = run.task, run.key
        updated = self.db.execute(
            """UPDATE tasks SET status='RUNNING',phase='PREPARING',
            reason=NULL,pid=?,updated=?,limits_json=?,retries=retries+?,held=0
            WHERE id=? AND scope=? AND session=? AND kind!='archived' AND
            ((?=0 AND status IN ('PENDING','PAUSED','INTERRUPTED')) OR (?=1 AND status='FAILED'))""",
            (os.getpid(), time.time(), encode(stored), int(automatic), task, *self.owner(key), int(retry), int(retry)),
        )
        if not updated.rowcount:
            raise ValueError('任务状态已变化')
        if started is None:
            previous = recovery.latest(self.db, task)
            if previous:
                uid, status = previous
                allowed = ('FAILED',) if retry else (*RESUMABLE, 'WAITING_USER')
                if status not in allowed or not recovery.checkpoint(self.db, self.owner(key), uid):
                    raise ValueError('检查点已失效或已被领取')
                recovery.check_operations(self.db, uid, lambda name: policy_for(self.agent, name),
                                          automatic=automatic)
            elif retry:
                raise ValueError('缺少失败执行记录')
            started = self._start_record(run, background=background, retry=retry,
                                         previous=previous[0] if previous else None)
        self.db.execute('UPDATE runs SET ceiling_json=? WHERE id=?', (encode(stored), run.id))
        if self.agent.loop.workflow:
            self.db.execute("""UPDATE runs SET last_turn=(SELECT coalesce(max(rowid),0) FROM turns)
                               WHERE id=? AND last_turn IS NULL""", (run.id,))
        self.db.execute('INSERT INTO task_runs(id,task,started) VALUES(?,?,?)', (run.id, task, started))

    def _launch(self, run, background):
        task, key = run.task, run.key
        if background:
            self.jobs[run.id] = run
        else:
            self.session_runtime(key).activate(run)
        run.worker = asyncio.create_task(self._drive(run))

    @staticmethod
    def _result_message(run, content, stop_reason, background):
        if run.requested:
            message = {
                'USER_STOP': '已取消，已完成的操作未回滚。',
                'USER_PAUSE': '已暂停，可用 /continue 恢复。',
            }.get(run.requested, '已保存进度。')
        else:
            message = content
            if stop_reason not in ('completed', 'waiting_user', 'partial'):
                message += '\n任务中断，可用 /status 检查进度。'
        if background:
            if run.requested == 'USER_PAUSE':
                message = f'已暂停，可用 /continue {run.id} 恢复。'
            elif stop_reason == 'completed':
                message = f'已完成，用 /result {run.id} 查看结果。'
            elif not run.requested:
                message = f'任务未完成，用 /status {run.id} 检查进度。'
        return message

    async def _watch_stop(self, run):
        while not run.requested:
            await asyncio.sleep(0.5)
            try:
                governance.require_active(self.db, run.epoch)
            except (ValueError, sqlite3.Error):
                run.interrupt('EMERGENCY_STOP')
                return

    async def _drive(self, run):
        key = run.key
        background = run.id in self.jobs
        label = f'[{key[1]} · {"后台 " + run.id if background else run.task}]'
        run.worker_started = True
        token = CURRENT_RUN.set(run)
        monitor = asyncio.create_task(self._watch_stop(run))
        try:
            run.check()
            run.consumed = run.inputs()
            req = AgentRequest(run.consumed, *run.context_key)
            run.waiting.clear()
            result = await self.agent.process(req, run=run)
            if result.stop_reason in ('cancelled', 'error'):
                await run.close_children()
                run.ended(result.stop_reason == 'error')
            self._notify_result(run, result, label, background)
            if self.on_result and not run.requested and not background:
                self.on_result(result)
        except asyncio.CancelledError:
            run.ended()
        except Exception as exc:
            if self.db.execute('SELECT status FROM runs WHERE id=?', (run.id,)).fetchone()[0] in LIVE:
                run.ended(True)
            self.notify(key, f'{label} 任务异常：{exc}')
        finally:
            CURRENT_RUN.reset(token)
            monitor.cancel()
            await asyncio.gather(monitor, return_exceptions=True)
            if run.timer:
                run.timer.cancel()
                await asyncio.gather(run.timer, return_exceptions=True)
            await run.close_children()
            if background:
                del self.jobs[run.id]
            else:
                self.session_runtime(key).release(run)

    def status(self, key, target='', *, background=False):
        rows = self.rows(key, 'background' if background else 'foreground')
        if target:
            rows = [row for row in rows if row[0] == target]
            if not rows:
                raise ValueError('本会话没有该任务')
        rows.sort(key=lambda row: row[1] not in LIVE)
        lines = []
        for task, status, phase, reason, held, *_ in rows:
            if not background and status in ('COMPLETED', 'CANCELLED') and lines:
                continue
            goal = self.db.execute(
                'SELECT text FROM task_inputs WHERE task=? ORDER BY rowid LIMIT 1', (task,)
            ).fetchone()[0]
            it, tools, tokens, elapsed, incomplete = usage(self.db, task)
            run = self._background_worker(task) if background else self.active.get(key)
            if run and task == run.task:
                elapsed += max(
                    0,
                    time.monotonic()
                    - run.started
                    - self.db.execute('SELECT elapsed FROM task_runs WHERE id=?', (run.id,)).fetchone()[0],
                )
            desc = '队列暂停' if held and status == 'PENDING' else reason or phase or ''
            latest = recovery.latest(self.db, task)
            display = latest[0] if background and latest else task
            attempt = f' · Run {latest[0]}' if latest and not background else ''
            lines.append(
                f'{display} {status} {desc}{attempt} · {it} 轮 · 工具 {tools} 次 · '
                f'Token {tokens}{"（不完整）" if incomplete else ""} · {elapsed:.1f}s · {goal[:60]}'
            )
            if status == 'FAILED' and latest:
                lines.append(f'  失败后可手动重试：/retry-run {latest[0]}')
            if status == 'WAITING_USER':
                body, expires = self.db.execute('SELECT body,expires FROM task_questions WHERE code=?',
                                                (reason,)).fetchone()
                lines.append(body + ('（已过期）' if expires <= time.time() else ''))
            for uid, state, calls, spent in self.db.execute(
                'SELECT id,state,calls,tokens FROM delegations WHERE parent=? ORDER BY rowid',
                (latest[0] if latest else None,)
            ):
                lines.append(f'  子助手 {uid} {state} · 模型 {calls} 次 · Token {spent}')
            if target:
                lines.extend(
                    f'  {name} {state} · {count} 次'
                    for name, state, count in self.db.execute(
                        """SELECT name,state,count(*) FROM task_ops WHERE task=?
                                 GROUP BY name,state""",
                        (task,),
                    )
                )
            if background and not target:
                continue
            for op, name, state in self.db.execute(
                """SELECT id,name,state FROM task_ops WHERE task=?
                    AND state IN ('UNKNOWN','RUNNING')""",
                (task,),
            ):
                lines.append(f'  {name} {state} {op}')
        return '\n'.join(lines) or '当前会话没有任务。'

    def resume(self, key, argument='', automatic=False):
        args = argument.split()
        target = args.pop(0) if args and '=' not in args[0] else None
        extra = {}
        for part in args:
            k, _, v = part.partition('=')
            extra[k] = int(v)
        if target and self.db.execute('SELECT 1 FROM runs WHERE id=?', (target,)).fetchone():
            return '继续执行 ' + self.continue_run(key, target, extra=extra)
        return '继续任务 ' + self.resume_task(key, target, extra, automatic)

    def resume_task(self, key, target, extra=None, automatic=False):
        job = self._job(key, target) if target else None
        if job:
            if job[0] not in (*RESUMABLE, 'PENDING'):
                raise ValueError('该后台任务不可恢复')
            task = target
        else:
            matches = [r for r in self.rows(key) if r[1] in RESUMABLE and (not target or r[0] == target)]
            if len(matches) != 1:
                raise ValueError('没有可恢复的任务或有多个候选，请查看 /status 并指定任务 ID')
            task = matches[0][0]
        expected = recovery.latest(self.db, task)
        self._continue(key, task, expected, extra, automatic, background=bool(job))
        return task

    def _run_target(self, key, uid):
        row = self.db.execute("""SELECT a.task,r.status,r.mode FROM runs r
            JOIN task_runs a ON a.id=r.id WHERE r.id=? AND r.scope=? AND r.session=?
            AND r.archived=0 AND r.parent_run_id IS NULL""", (uid, *self.owner(key))).fetchone()
        if not row or recovery.latest(self.db, row[0]) != (uid, row[1]):
            raise ValueError('本会话没有该执行或已有后续执行')
        return row

    def continue_run(self, key, uid, *, retry=False, extra=None):
        task, status, mode = self._run_target(key, uid)
        if status not in (('FAILED',) if retry else RESUMABLE):
            raise ValueError('当前执行状态不允许此操作')
        return self._continue(key, task, (uid, status), extra, False,
                              background=mode == 'background', retry=retry)

    def stop_run(self, key, uid, *, pause):
        task, status, mode = self._run_target(key, uid)
        run = self._background_worker(task) if mode == 'background' else self.active.get(key)
        if not pause and status in (*RESUMABLE, 'WAITING_USER', 'FAILED'):
            with transaction(self.db, immediate=True):
                self._run_target(key, uid)
                if not recovery.checkpoint(self.db, self.owner(key), uid):
                    raise ValueError('检查点已失效或已被领取')
                self.session_runtime(key).withdraw(task)
                self.db.execute("UPDATE tasks SET status='CANCELLED',reason='USER_STOP' WHERE id=?", (task,))
            return
        if status not in LIVE or not run or run.id != uid:
            raise ValueError('只能控制本进程正在执行的 Run')
        self.interrupt_task(key, task, pause=pause)

    def _continue(self, key, task, expected, extra, automatic, *, background, retry=False):
        if not getattr(self.agent, 'team_factory', None) and self.db.execute(
            "SELECT 1 FROM delegations WHERE parent=? LIMIT 1", (expected[0] if expected else None,)
        ).fetchone():
            raise ValueError('该任务包含子助手，请使用 --online --multi-agent 启动后再恢复。')
        if expected and not recovery.checkpoint(self.db, self.owner(key), expected[0]):
            raise ValueError('检查点已失效或已被领取')
        if expected and key[0] == CLI and not automatic and not background:
            from file_tools import reconcile
            reconcile(self, expected[0])
        return self._start(key, task, extra, automatic, background=background,
                           expected=expected, retry=retry)

    def recover_channel(self, key):
        recover(self.db, self.owner(key)[0], notify_interruption=self.remote)
        self.inbox.recover(key)

    def startup(self, key, automatic=False):
        if key[0] != CLI:
            self.recover_channel(key)
            return ''
        if key in self.seen or key in self.active:
            return ''
        self.seen.add(key)
        recover(self.db, self.owner(key)[0])
        if not self.hold(key, True, startup=True):
            return '本会话正由其他终端执行，未改变任务队列。'
        jobs = [(recovery.latest(self.db, r[0]) or r)[0] for r in self.rows(key, 'background')
                if r[1] in (*RESUMABLE, 'PENDING')]
        if jobs:
            self.notify(key, '后台任务未自动恢复：' + '、'.join(jobs) + '。用 /continue ID 继续。')
        rows = self.rows(key)
        if not rows:
            return ''
        task, status, _, reason, _, updated, retries = rows[0]
        if (
            automatic
            and status == 'INTERRUPTED'
            and reason in ('PROCESS_CRASH', 'SYSTEM_SHUTDOWN')
            and 0 <= time.time() - updated <= 86400
            and retries < 3
            and len([r for r in rows if r[1] in RESUMABLE]) == 1
            and not self.pending(key)
        ):
            if (
                all(
                    policy_for(self.agent, t['function']['name']).safe_retry
                    and not policy_for(self.agent, t['function']['name']).side_effect
                    for t in self.agent.loop.tools
                )
                and not self.db.execute(
                    "SELECT 1 FROM task_ops WHERE task=? AND state='UNKNOWN'", (task,)
                ).fetchone()
            ):
                try:
                    return self.resume(key, task, True)
                except ValueError:
                    pass
        if any(r[1] == 'WAITING_USER' for r in rows):
            return self.status(key) + '\n请用 /answer 问题编号 回答，或 /stop 任务ID 取消。'
        if any(r[1] in (*RESUMABLE, 'PENDING') for r in rows):
            return self.status(key) + '\n未自动执行。可用 /continue 或 /queue resume。'
        return ''

    def control(self, key, command, arg=''):
        arg = arg.strip()
        if command in ('/status', '/result', '/trace', '/audit', '/plan') and arg:
            target, sep, options = arg.partition(' ') if command == '/trace' else (arg, '', '')
            record = run_store.get(self.db, self.owner(key), target)
            if record and record.mode == 'background' and record.parent_run_id is None:
                if command == '/result':
                    return self._job_control(key, command, arg, run_store.background(self.db, self.owner(key), arg))
                batch, _, _ = self._run_target(key, target)
                arg = batch + sep + options
        if command in ('/trace', '/usage', '/capabilities'):
            if key[0] != CLI or self.remote:
                raise PermissionError('诊断仅限本机终端')
            import diagnostics
            if command == '/trace':
                return diagnostics.trace(self, key, arg)
            if command == '/capabilities':
                return self.agent.loop.execute.describe(arg)
            if arg != 'today':
                raise ValueError('用法 /usage today')
            return diagnostics.today(self.db)
        if command in ('/plan', '/answer', '/change') and key[0] == CLI:
            from workflow import control
            return control(self, key, command, arg)
        if command in MEMORY_COMMANDS:
            if key[0] != CLI or not self.agent.memory:
                raise ValueError('当前来源未启用长期记忆')
            return self.agent.memory.command(key[1], command, arg)
        if command in ('/approvals', '/approve', '/deny', '/audit'):
            return approvals.control(self, key, command, arg)
        if command == '/retry-run':
            if key[0] != CLI or self.remote:
                raise PermissionError('重试执行仅限本机')
            return '重新执行 ' + self.continue_run(key, arg, retry=True)
        if command in ('/pause', '/stop') and self.db.execute('SELECT 1 FROM runs WHERE id=?', (arg,)).fetchone():
            self.stop_run(key, arg, pause=command == '/pause')
            return '已提交执行控制请求。'
        if command == '/bg':
            return self.background(key, arg)
        if command == '/jobs':
            return self.status(key, background=True)
        job = self._job(key, arg) if arg and command in ('/status', '/result', '/pause', '/stop') else None
        if job or command in ('/result', '/status'):
            return self._job_control(key, command, arg, job)
        return self._foreground_control(key, command, arg)

    def _foreground_control(self, key, command, arg):
        run = self.active.get(key)
        if command == '/cancel-agent':
            if key[0] != CLI or not run or not run.team or not arg:
                raise ValueError('请在前台协作时使用 /cancel-agent 子助手ID')
            return run.team.cancel(arg)
        if command == '/continue':
            return self.resume(key, arg)
        if command in ('/stop', '/pause', '/queue') and not (command == '/queue' and not arg):
            self._check_owner(key)
        if command == '/queue':
            return self._queue(key, arg)
        if command == '/steer':
            if not run or not run.accepting:
                raise ValueError('没有可补充的任务')
            return self.submit(key, arg, mode='steer')
        if command not in ('/stop', '/pause'):
            raise ValueError('未知控制命令')
        outcome = self._interrupt(key, command == '/pause', arg, run)
        return {
            'cancelled': '已取消 ' + arg,
            'all': '已处理本会话的前台队列和后台任务。',
            'idle': '当前没有前台任务，已处理队列。',
            'cancelling': '正在取消并清理。',
            'pausing': '正在暂停并保存进度。',
        }[outcome]

    def _queue(self, key, arg):
        if arg == 'resume':
            self.hold(key, False)
            self._advance(key)
            return '队列已恢复。'
        if arg == 'clear':
            self._cancel_saved(key, None, pending_only=True)
            return '已清空队列。'
        if not arg:
            return (
                '\n'.join(f'{r[0]} {"暂停" if r[4] else "等待"}' for r in self.pending(key)) or '队列为空。'
            )
        return self.submit(key, arg, mode='queue')

    def _job_control(self, key, command, arg, job):
        if command == '/result':
            if not job:
                raise ValueError('请用 /jobs 查看本会话的后台任务 ID')
            if job[0] == 'COMPLETED':
                return job[1]
            return f'当前状态 {job[0]}' + (
                f'，上次执行的部分结果如下。\n{job[1]}' if job[1] else '，尚无结果。'
            )
        if command == '/status':
            return self.status(key, arg, background=bool(job))
        if self._interrupt_job(key, arg, command == '/pause'):
            return f'后台任务 {arg} 正在处理请求。'
        return '已取消 ' + arg

    def interrupt_task(self, key, task, *, pause):
        """Single-target control. Never interpret a client ID as a bulk action."""
        if not task or task == 'all':
            raise ValueError('请指定单个任务 ID')
        if self._job(key, task):
            self._interrupt_job(key, task, pause)
            return
        self._check_owner(key)
        self._interrupt(key, pause, task, self.active.get(key))

    def _interrupt_job(self, key, arg, pause):
        worker = self._background_worker(arg)
        if worker:
            worker.interrupt('USER_PAUSE' if pause else 'USER_STOP')
            return True
        if not pause and self._cancel_saved(key, arg):
            return False
        raise ValueError('该后台任务未在本进程运行')

    def _interrupt_buffer(self, key, pause):
        self.inbox.cancel_timer(key)
        if pause:
            self.inbox.flush(key, hold=True)
        else:
            with transaction(self.db):
                self.db.execute("""UPDATE input_queue SET status='CANCELLED'
                    WHERE scope=? AND session=? AND status='BUFFERED'""", self.owner(key))

    def _interrupt(self, key, pause, arg, run):
        if pause and arg and (not run or arg != run.task):
            raise ValueError('只能暂停本会话正在执行的前台任务')
        if not pause and arg and arg != 'all' and (not run or arg != run.task):
            if not self._cancel_saved(key, arg):
                raise ValueError('当前会话没有该待处理任务')
            return 'cancelled'
        self._interrupt_buffer(key, pause)
        self.hold(key, True)
        if not pause and arg == 'all':
            self._cancel_saved(key, None)
            for worker in self.jobs.values():
                if worker.key == key:
                    worker.interrupt('USER_STOP')
            if not run:
                return 'all'
        if not run:
            return 'idle'
        run.interrupt('USER_PAUSE' if pause else 'USER_STOP')
        return 'pausing' if pause else 'cancelling'

    def _cancel_saved(self, key, task, pending_only=False):
        with transaction(self.db, immediate=True):
            if task is None or not self._job(key, task):
                self._check_owner(key)
            count = self.session_runtime(key).withdraw(task)
            return count + self.db.execute(
                """UPDATE tasks SET status='CANCELLED',reason='USER_STOP'
                WHERE scope=? AND session=? AND kind!='archived' AND (id=? OR ? IS NULL) AND
                ((status='PENDING' AND (?=0 OR kind='foreground')) OR (?=0 AND status IN ('PAUSED','INTERRUPTED','WAITING_USER','FAILED')))""",
                (*self.owner(key), task, task, int(pending_only), int(pending_only)),
            ).rowcount

    def reset(self, key):
        if self.sessions.resolve(key[0]) != key[1]:
            raise ValueError('请先切换到目标会话')
        with transaction(self.db, immediate=True):
            if any(r[1] in LIVE for kind in ('foreground', 'background') for r in self.rows(key, kind)):
                raise ValueError('请先停止本会话中的任务')
            self.sessions.mark_reset(*key)
            self.db.execute("UPDATE runs SET archived=1 WHERE scope=? AND session=?", self.owner(key))
            self.db.execute("UPDATE file_backups SET archived=1 WHERE scope=? AND session=?", self.owner(key))
            self.db.execute("UPDATE input_queue SET status='ARCHIVED' WHERE scope=? AND session=?",
                            self.owner(key))
            self.db.execute(
                """UPDATE tasks SET status='CANCELLED',reason='USER_STOP'
                   WHERE scope=? AND session=? AND kind!='archived'
                   AND status IN ('PENDING','PAUSED','INTERRUPTED','WAITING_USER','BUFFERED')""",
                self.owner(key),
            )
            self.db.execute("UPDATE tasks SET kind='archived' WHERE scope=? AND session=?", self.owner(key))
            self.db.execute(
                """UPDATE deliveries SET state='CANCELLED', lease=NULL
                WHERE scope=? AND session=? AND state IN ('RETRY','PENDING','SENDING')""",
                self.owner(key),
            )
        self.inbox.cancel_timer(key)

    async def close(self):
        self.closing = True
        for key in list(self.inbox.timers):
            self.inbox.cancel_timer(key)
            if key[0] == CLI:
                self.inbox.flush(key, hold=True)
        workers = []
        for run in [*self.active.values(), *self.jobs.values()]:
            run.interrupt('SYSTEM_SHUTDOWN')
            workers.append(run.worker)
        await asyncio.gather(*workers, return_exceptions=True)
        if self.agent.extractor and not self.remote:
            await self.agent.extractor.close()
