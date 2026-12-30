"""One foreground run per session. Control messages bypass the execution lock."""

import governance
import run_store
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


class SubmissionConflict(ValueError):
    """A local request ID is already bound to a different or reset input."""


@dataclass(frozen=True)
class Submission:
    task_id: str
    action: str

    def describe(self):
        labels = {'started': '开始任务 ', 'queued': '已排队 ', 'steered': '已补充到任务 '}
        return labels[self.action] + self.task_id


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
        self.buffers = {}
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
            label = f'[{run.key[1]} · {"后台 " if background else ""}{run.task}]'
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

    def rows(self, key, kind='foreground'):
        return self.db.execute(
            """SELECT id,status,phase,reason,held,updated,retries FROM tasks
            WHERE scope=? AND session=? AND kind=? ORDER BY rowid DESC""",
            (*self.owner(key), kind),
        ).fetchall()

    def pending(self, key):
        return self.db.execute(
            """SELECT id,status,phase,reason,held,updated,retries FROM tasks
            WHERE scope=? AND session=? AND kind='foreground' AND status='PENDING' ORDER BY rowid""",
            self.owner(key),
        ).fetchall()

    def hold(self, key, value, *, startup=False):
        with transaction(self.db, immediate=True):
            if startup and self._peer_running(key):
                return False
            self._check_owner(key)
            self.db.execute(
                """UPDATE tasks SET held=? WHERE scope=? AND session=?
                AND kind='foreground' AND status='PENDING'""",
                (int(value), *self.owner(key)),
            )
            return True

    def _peer_running(self, key):
        owner = self.db.execute(
            """SELECT id FROM tasks WHERE scope=? AND session=? AND kind='foreground'
               AND status IN ('RUNNING','PAUSING','CANCELLING')""",
            self.owner(key),
        ).fetchone()
        run = self.active.get(key)
        return owner is not None and (not run or run.task != owner[0])

    def _check_owner(self, key):
        if self._peer_running(key):
            raise ValueError('本会话正由其他终端执行，请在原终端操作或切换会话。')

    def _enqueue(self, key, parts, held=False, kind='foreground'):
        with transaction(self.db):
            return self._insert(key, parts, held, kind)

    def _insert(self, key, parts, held, kind='foreground'):
        task = uuid4().hex[:12]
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
        self.db.executemany(
            'INSERT INTO task_inputs VALUES (?,?,?,?)', [(mid, task, at, text) for mid, at, text in parts]
        )
        return task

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
                """SELECT status FROM tasks WHERE scope=? AND session=? AND kind='foreground'
                   ORDER BY updated DESC, rowid DESC LIMIT 1""",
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
            and key not in self.buffers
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
            loop = asyncio.get_running_loop()
            if key in self.buffers:
                parts, until, timer = self.buffers[key]
                timer.cancel()
            else:
                parts, until = [], loop.time() + channel.maximum
            parts.append(part)
            timer = loop.call_at(min(until, loop.time() + channel.quiet), self.flush, key)
            self.buffers[key] = (parts, until, timer)
            return '已接收'
        return self._route(key, [part], mode or channel.mode).describe()

    def flush(self, key):
        if key[0] != CLI:
            return self.inbox.flush(key)
        if key in self.buffers:
            parts, _, timer = self.buffers.pop(key)
            timer.cancel()
            return self._route(key, parts, self.channels[key[0].channel].mode).describe()

    def submit_local(self, key, text, mode, request_id=None):
        """Explicit local tasks bypass terminal phrase recognition and debounce."""
        if self.remote or key[0] != CLI:
            raise PermissionError('仅支持本地任务')
        self._check_submission(text)
        if mode not in ('queue', 'steer', 'interrupt'):
            raise ValueError('提交方式无效')
        if request_id is None and mode == 'steer' and (key not in self.active or not self.active[key].accepting):
            raise ValueError('没有可补充的任务')
        return self._route(key, [(uuid4().hex, time.time(), text)], mode, request_id)

    def _route(self, key, parts, mode, request_id=None):
        run = self.active.get(key)
        steer = run and run.accepting and mode != 'queue'
        if steer and request_id is None:
            for mid, at, text in parts:
                run.add(text, mode == 'interrupt', mid, at)
            return Submission(run.task, 'steered')
        # Claim, input and receipt are indivisible. Launch/wake only after commit.
        with transaction(self.db, immediate=True):
            if request_id is not None:
                receipt = (*self.owner(key), request_id)
                old = self.db.execute("""
                    SELECT t.id,s.action,s.mode,i.text,t.kind FROM local_submissions s
                    JOIN task_inputs i ON i.id=s.input_id JOIN tasks t ON t.id=i.task
                    WHERE s.scope=? AND s.session=? AND s.request_id=?
                """, receipt).fetchone()
                if old:
                    if old[2:] != (mode, parts[0][2], 'foreground'):
                        raise SubmissionConflict('请求 ID 已使用')
                    return Submission(old[0], old[1])
                if mode == 'steer' and not steer:
                    raise ValueError('没有可补充的任务')
            if steer:
                mid, received, text = parts[0]
                self.db.execute('INSERT INTO task_inputs VALUES (?,?,?,?)', (mid, run.task, received, text))
                result = Submission(run.task, 'steered')
            else:
                self._check_owner(key)
                pending = self.pending(key)
                held = bool((pending and pending[0][4]) or (run and run.requested))
                task = self._insert(key, parts, held)
                start = not run and (not pending or mode != 'queue')
                if start:
                    claimed = Run(self, key, task, self.agent.loop.limits)
                    self._claim(claimed, asdict(claimed.limits), False)
                result = Submission(task, 'started' if start else 'queued')
            if request_id is not None:
                self.db.execute('INSERT INTO local_submissions VALUES(?,?,?,?,?,?)',
                                (*receipt, parts[0][0], mode, result.action))
        if steer:
            run.append_committed(text, mode == 'interrupt')
        elif start:
            self._launch(claimed, False)
        else:
            self._advance(key)
        return result

    def _advance(self, key):
        if self.closing or key in self.active or governance.policy(self.db)[0]:
            return
        with transaction(self.db, immediate=True):
            if governance.policy(self.db)[0] or self._peer_running(key):
                return
            queue = self.pending(key)
            if not queue or queue[0][4]:
                return
            task = queue[0][0]
            limits, stored = remaining(self.db, task)
            run = Run(self, key, task, limits)
            self._claim(run, stored, False)
        self._launch(run, False)

    def _check_slot(self):
        if self.closing or len(self.jobs) >= MAX_BACKGROUND:
            raise ValueError('后台任务入口已关闭或并发已满，请稍后再试。')

    def background(self, key, text):
        governance.require_active(self.db)
        if not text.strip():
            raise ValueError('请用 /bg 任务内容')
        self._check_slot()
        task = self._enqueue(key, [(uuid4().hex, time.time(), text)], kind='background')
        self._start(key, task, background=True)
        return '已启动后台任务 ' + task

    def _job(self, key, task):
        return self.db.execute(
            """SELECT status,answer FROM tasks WHERE scope=? AND session=?
               AND kind='background' AND id=?""",
            (*self.owner(key), task),
        ).fetchone()

    def _start(self, key, task, extra=None, automatic=False, *, background=False):
        if not background and key in self.active:
            raise ValueError('本会话已有前台任务')
        if background:
            self._check_slot()
            # Control and notifications stay with the owner. Model history is private to the job.
            source = MessageSource('background', key[0].user_id, task)
            context_key = self.key(source)
        with transaction(self.db, immediate=True):
            if not background:
                self._check_owner(key)
            limits, stored = remaining(self.db, task, extra)
            run = Run(self, key, task, limits)
            if background:
                run.context_key = context_key
            self._claim(run, stored, automatic, background=background)
        self._launch(run, background)

    def _claim(self, run, stored, automatic, *, background=False):
        governance.require_active(self.db, run.epoch)
        task, key = run.task, run.key
        updated = self.db.execute(
            """UPDATE tasks SET status='RUNNING',phase='PREPARING',
            reason=NULL,pid=?,updated=?,limits_json=?,retries=retries+?,held=0
            WHERE id=? AND scope=? AND session=? AND kind!='archived' AND status IN ('PENDING','PAUSED','INTERRUPTED')""",
            (os.getpid(), time.time(), encode(stored), int(automatic), task, *self.owner(key)),
        )
        if not updated.rowcount:
            raise ValueError('任务状态已变化')
        if self.agent.loop.workflow:
            self.db.execute('INSERT OR IGNORE INTO history_limits SELECT ?,coalesce(max(rowid),0) FROM turns',
                            (task,))
        previous = self.db.execute(
            """SELECT id FROM runs WHERE id=(
                SELECT id FROM task_runs WHERE task=? ORDER BY rowid DESC LIMIT 1)
                AND status IN ('PAUSED','INTERRUPTED','WAITING_USER')""", (task,)
        ).fetchone()
        started = time.time()
        run_store.start(self.db, self.owner(key), run.id, started=started, pid=os.getpid(),
                        mode='background' if background else 'foreground',
                        limits=asdict(run.limits), resumed_from=previous[0] if previous else None)
        self.db.execute('INSERT INTO task_runs(id,task,started) VALUES(?,?,?)', (run.id, task, started))

    def _launch(self, run, background):
        task, key = run.task, run.key
        if background:
            self.jobs[task] = run
        else:
            self.active[key] = run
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
                message = f'已暂停，可用 /continue {run.task} 恢复。'
            elif stop_reason == 'completed':
                message = f'已完成，用 /result {run.task} 查看结果。'
            elif not run.requested:
                message = f'任务未完成，用 /status {run.task} 检查进度。'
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
        background = run.task in self.jobs
        label = f'[{key[1]} · {"后台 " if background else ""}{run.task}]'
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
            if self.db.execute('SELECT status FROM tasks WHERE id=?', (run.task,)).fetchone()[0] in LIVE:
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
                del self.jobs[run.task]
            else:
                del self.active[key]
                self._advance(key)

    def status(self, key, target='', *, background=False):
        rows = self.rows(key, 'background' if background else 'foreground')
        if target:
            rows = [row for row in rows if row[0] == target]
            if not rows:
                raise ValueError('本会话没有该任务')
        rows.sort(key=lambda row: row[1] not in LIVE)
        lines = []
        for task, status, phase, reason, held, *_ in rows:
            if not background and status in ('COMPLETED', 'CANCELLED', 'FAILED') and lines:
                continue
            goal = self.db.execute(
                'SELECT text FROM task_inputs WHERE task=? ORDER BY rowid LIMIT 1', (task,)
            ).fetchone()[0]
            it, tools, tokens, elapsed, incomplete = usage(self.db, task)
            run = self.jobs.get(task) if background else self.active.get(key)
            if run and task == run.task:
                elapsed += max(
                    0,
                    time.monotonic()
                    - run.started
                    - self.db.execute('SELECT elapsed FROM task_runs WHERE id=?', (run.id,)).fetchone()[0],
                )
            desc = '队列暂停' if held and status == 'PENDING' else reason or phase or ''
            lines.append(
                f'{task} {status} {desc} · {it} 轮 · 工具 {tools} 次 · '
                f'Token {tokens}{"（不完整）" if incomplete else ""} · {elapsed:.1f}s · {goal[:60]}'
            )
            if status == 'WAITING_USER':
                body, expires = self.db.execute('SELECT body,expires FROM task_questions WHERE code=?',
                                                (reason,)).fetchone()
                lines.append(body + ('（已过期）' if expires <= time.time() else ''))
            for uid, state, calls, spent in self.db.execute(
                'SELECT id,state,calls,tokens FROM delegations WHERE parent=? ORDER BY rowid', (task,)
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
        if not getattr(self.agent, 'team_factory', None) and self.db.execute(
            "SELECT 1 FROM delegations WHERE parent=? LIMIT 1", (task,)
        ).fetchone():
            raise ValueError('该任务包含子助手，请使用 --online --multi-agent 启动后再恢复。')
        if key[0] == CLI and not automatic and not job:
            from file_tools import reconcile
            reconcile(self, task)
        for (name,) in self.db.execute("SELECT name FROM task_ops WHERE task=? AND state='UNKNOWN'", (task,)):
            policy = policy_for(self.agent, name)
            if policy.side_effect or not policy.safe_retry:
                raise ValueError(f'{name} 结果未知，已阻止续跑。请先核验操作，再用新任务接续。')
        self._start(key, task, extra, automatic, background=bool(job))
        return task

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
        jobs = [r[0] for r in self.rows(key, 'background') if r[1] in (*RESUMABLE, 'PENDING')]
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
        worker = self.jobs.get(arg)
        if worker:
            worker.interrupt('USER_PAUSE' if pause else 'USER_STOP')
            return True
        if not pause and self._cancel_saved(key, arg):
            return False
        raise ValueError('该后台任务未在本进程运行')

    def _interrupt_buffer(self, key, pause, run):
        if key[0] != CLI:
            self.inbox.cancel_timer(key)
            if pause:
                self.inbox.flush(key, hold=True)
            else:
                with transaction(self.db):
                    self.db.execute(
                        """UPDATE tasks SET status='CANCELLED',reason='USER_STOP'
                        WHERE scope=? AND session=? AND status='BUFFERED'""",
                        self.owner(key),
                    )
            return
        if key in self.buffers:
            parts, _, timer = self.buffers.pop(key)
            timer.cancel()
            if pause:
                if run and run.accepting:
                    for mid, at, text in parts:
                        run.add(text, False, mid, at)
                else:
                    self._enqueue(key, parts, True)

    def _interrupt(self, key, pause, arg, run):
        if pause and arg and (not run or arg != run.task):
            raise ValueError('只能暂停本会话正在执行的前台任务')
        if not pause and arg and arg != 'all' and (not run or arg != run.task):
            if not self._cancel_saved(key, arg):
                raise ValueError('当前会话没有该待处理任务')
            return 'cancelled'
        self._interrupt_buffer(key, pause, run)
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
            return self.db.execute(
                """UPDATE tasks SET status='CANCELLED',reason='USER_STOP'
                WHERE scope=? AND session=? AND kind!='archived' AND (id=? OR ? IS NULL) AND
                ((status='PENDING' AND (?=0 OR kind='foreground')) OR (?=0 AND status IN ('PAUSED','INTERRUPTED','WAITING_USER')))""",
                (*self.owner(key), task, task, int(pending_only), int(pending_only)),
            ).rowcount

    def reset(self, key):
        if self.sessions.resolve(key[0]) != key[1]:
            raise ValueError('请先切换到目标会话')
        with transaction(self.db, immediate=True):
            if any(r[1] in LIVE for kind in ('foreground', 'background') for r in self.rows(key, kind)):
                raise ValueError('请先停止本会话中的任务')
            self.sessions.mark_reset(*key)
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
        if key in self.buffers:
            self.buffers.pop(key)[2].cancel()

    async def close(self):
        self.closing = True
        for key in list(self.inbox.timers):
            self.inbox.cancel_timer(key)
        for key, (parts, _, timer) in list(self.buffers.items()):
            timer.cancel()
            self._enqueue(key, parts, True)
        self.buffers.clear()
        workers = []
        for run in [*self.active.values(), *self.jobs.values()]:
            run.interrupt('SYSTEM_SHUTDOWN')
            workers.append(run.worker)
        await asyncio.gather(*workers, return_exceptions=True)
        if self.agent.extractor and not self.remote:
            await self.agent.extractor.close()
