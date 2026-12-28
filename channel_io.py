"""Durable event intake and ordered, leased reply delivery."""

from contextvars import ContextVar

import governance
import asyncio
from dataclasses import dataclass, field
import logging
import sqlite3
import time
from uuid import uuid4

from storage import transaction


@dataclass(frozen=True)
class Acceptance:
    input_id: str
    duplicate: bool


class Inbox:
    def __init__(self, manager):
        self.manager = manager
        self.db = manager.db
        self.timers = {}

    def accept(self, key, event, text, channel, mode=None, *, context='', attachments=()):
        scope, _ = self.manager.owner(key)
        if not isinstance(event, str) or not event.strip() or len(event) > 512:
            raise ValueError('需要有效的平台事件 ID')
        if self.manager.closing or not isinstance(text, str) or not text.strip():
            raise ValueError('任务入口已关闭或内容为空')
        with transaction(self.db, immediate=True):
            old = self.db.execute(
                'SELECT input_id FROM channel_events WHERE scope=? AND event=?', (scope, event)
            ).fetchone()
            if old:
                return Acceptance(old[0], True)
            mid, now = uuid4().hex, time.time()
            self.db.execute('INSERT INTO channel_events VALUES(?,?,?)', (scope, event, mid))
            if context:
                self.db.execute('INSERT INTO reply_context VALUES(?,?)', (mid, context))
            if attachments:
                from attachments import store
                store(self.db, mid, attachments)
            if (not attachments and self.manager.remote and text.strip().upper().startswith(('答 Q', '改 Q'))
                    and (self.manager.agent.loop.workflow or self.db.execute(
                        'SELECT 1 FROM task_questions q JOIN tasks t ON q.task=t.id WHERE t.scope=?',
                        (scope,)
                    ).fetchone())):
                from workflow import resolve
                try:
                    task = resolve(self.manager, key, text.strip()[1:], mid, now, text.strip()[0] == '改')
                except ValueError:
                    # A bad code must not stall the platform cursor or reach the model.
                    task = self.manager._insert(key, [(mid, now, '无效问题编号')], False, kind='archived')
                    self.db.execute("UPDATE tasks SET status='CANCELLED' WHERE id=?", (task,))
                    self.manager.outbox.stage_for(mid, task, self.manager.owner(key), '问题不存在、已处理或已过期。')
                else:
                    if self.db.execute('SELECT status FROM tasks WHERE id=?', (task,)).fetchone()[0] == 'INTERRUPTED':
                        self.manager.outbox.stage_for(mid, task, self.manager.owner(key), '回答已保存，原任务额度不足。')
                    else:
                        asyncio.get_running_loop().call_soon(self.manager._advance, key)
                return Acceptance(mid, False)
            row = self._buffer(key)
            if row:
                task = row[0]
                self.db.execute('INSERT INTO task_inputs VALUES(?,?,?,?)', (mid, task, now, text))
            else:
                task = self.manager._insert(key, [(mid, now, text)], False)
            due = now
            if mode is None and channel.quiet:
                first = self.db.execute(
                    'SELECT min(received) FROM task_inputs WHERE task=?', (task,)
                ).fetchone()[0]
                due = min(first + channel.maximum, now + channel.quiet)
            self.db.execute("UPDATE tasks SET status='BUFFERED',updated=? WHERE id=?", (due, task))
        self.cancel_timer(key)
        if due <= now:
            self._ready(key, mode or channel.mode)
        else:
            self._schedule(key, due - now)
        return Acceptance(mid, False)

    def _buffer(self, key):
        return self.db.execute(
            """SELECT id,updated FROM tasks WHERE scope=? AND session=?
            AND kind='foreground' AND status='BUFFERED'""",
            self.manager.owner(key),
        ).fetchone()

    def cancel_timer(self, key):
        timer = self.timers.pop(key, None)
        if timer:
            timer.cancel()

    def _schedule(self, key, delay):
        self.timers[key] = asyncio.get_running_loop().call_later(delay, self._ready, key)

    def _ready(self, key, mode=None):
        self.cancel_timer(key)
        try:
            row = self._buffer(key)
            if row and row[1] > time.time():
                self._schedule(key, row[1] - time.time())
                return
            if row:
                self.flush(key, mode, due_only=True)
            else:
                self.manager._advance(key)
        except sqlite3.Error:
            logging.exception('渠道消息已保存，稍后重试调度')
            self._schedule(key, 1)

    def flush(self, key, mode=None, *, hold=False, due_only=False):
        self.cancel_timer(key)
        manager = self.manager
        mode = mode or manager.channel(key).mode
        run = manager.active.get(key)
        attach = run and run.accepting and mode != 'queue' and not hold
        with transaction(self.db, immediate=True):
            row = self._buffer(key)
            if not row:
                return
            # Another process may have extended the quiet period before this lock.
            if due_only and row[1] > time.time():
                self._schedule(key, row[1] - time.time())
                return
            task = row[0]
            if attach and self.db.execute('''SELECT 1 FROM attachment_evidence e JOIN task_inputs i
                                            ON i.id=e.input WHERE i.task=?''', (task,)).fetchone():
                attach = False
            if attach:
                parts = self.db.execute(
                    'SELECT text FROM task_inputs WHERE task=? ORDER BY rowid', (task,)
                ).fetchall()
                self.db.execute('UPDATE task_inputs SET task=? WHERE task=?', (run.task, task))
                self.db.execute('DELETE FROM tasks WHERE id=?', (task,))
            else:
                pending = manager.pending(key)
                held = hold or bool((pending and pending[0][4]) or (run and run.requested))
                self.db.execute(
                    "UPDATE tasks SET status='PENDING',held=?,updated=? WHERE id=?",
                    (int(held), time.time(), task),
                )
        if attach:
            for (text,) in parts:
                run.append_committed(text, mode == 'interrupt')
        elif not hold:
            manager._advance(key)

    def recover(self, key):
        if key not in self.timers and self._buffer(key):
            self._ready(key)
        if key not in self.manager.active and self.manager.pending(key):
            self.manager._advance(key)


@dataclass(frozen=True)
class Reply:
    id: str
    text: str
    epoch: int | None = field(default=None, compare=False, repr=False)


_permit = ContextVar('delivery_permit', default=None)


def check_delivery(*, confirmed=False):
    # Scoped to the sending coroutine, including any credential refresh.
    guard = _permit.get()
    if guard:
        guard(confirmed)


class Outbox:
    def __init__(self, db):
        self.db = db

    def stage(self, run, body):
        self.stage_for(run.id, run.task, run.manager.owner(run.key), body)

    def stage_for(self, delivery, task, owner, body):
        # Owned by the transaction that records the task or the reply event.
        self.db.execute(
            """INSERT INTO deliveries(id,task,scope,session,body) VALUES(?,?,?,?,?)""",
            (delivery, task, *owner, body),
        )

        self.db.execute('''INSERT INTO delivery_sources SELECT ?,id FROM task_inputs
                           WHERE task=? ORDER BY rowid DESC LIMIT 1''', (delivery, task))

    def _discard_stale(self, now):
        self.db.execute("""UPDATE deliveries SET state='CANCELLED',body=''
            WHERE state IN ('PENDING','RETRY','SENDING','FAILED') AND id IN (
                SELECT r.delivery FROM shared_replies r LEFT JOIN active_shares a
                ON a.id=r.grant_id AND a.until>? WHERE a.id IS NULL)""", (now,))
        self.db.execute('''UPDATE deliveries SET state='CANCELLED' WHERE state IN ('PENDING','RETRY','SENDING')
            AND id IN (SELECT q.delivery FROM task_questions q JOIN tasks t ON t.id=q.task
            WHERE q.expires<=? OR q.answer IS NOT NULL OR t.status!='WAITING_USER')''', (now,))

    def outstanding(self, owner):
        return self.db.execute(
            """SELECT id,state,attempts FROM deliveries WHERE scope=? AND session=?
            AND state IN ('PENDING','RETRY','SENDING','FAILED') ORDER BY rowid""",
            owner,
        ).fetchall()

    def local(self, owner, delivery, notify):
        now = time.time()
        with transaction(self.db, immediate=True):
            if governance.policy(self.db)[0]:
                return None
            self._discard_stale(now)
            row = self.db.execute(
                """SELECT body FROM deliveries WHERE scope=? AND session=? AND id=?
                AND (state IN ('PENDING','RETRY') OR (state='SENDING' AND due<=?))""",
                (*owner, delivery, now),
            ).fetchone()
            if not row:
                return False
            lease = self._lease(delivery, now)
        ok = notify(row[0])
        self._finish(delivery, lease, 'local' if ok else None, None, 1)
        return ok

    def _lease(self, mid, now):
        lease = uuid4().hex
        self.db.execute(
            """UPDATE deliveries SET state='SENDING',lease=?,attempts=attempts+1,
                        due=? WHERE id=?""",
            (lease, now + 60, mid),
        )
        return lease

    def _claim(self, owner, now):
        # Idle gateways should not repeatedly take a write lock.
        if not self.db.execute(
            """SELECT 1 FROM deliveries WHERE scope=? AND session=?
                AND state IN ('PENDING','RETRY','SENDING') AND due<=? LIMIT 1""",
            (*owner, now),
        ).fetchone():
            return None
        with transaction(self.db, immediate=True):
            if governance.policy(self.db)[0]:
                return None
            self._discard_stale(now)
            self.db.execute("""UPDATE deliveries SET state='FAILED',lease=NULL,error='Unconfirmed'
                WHERE scope=? AND session=? AND state IN ('RETRY','SENDING')
                AND attempts>=5 AND due<=?""", (*owner, now))
            row = self.db.execute(
                """SELECT id,body,due,attempts FROM deliveries
                WHERE scope=? AND session=? AND state IN ('PENDING','RETRY','SENDING')
                ORDER BY rowid LIMIT 1""",
                owner,
            ).fetchone()
            if not row or row[2] > now:
                return None
            lease = self._lease(row[0], now)
            return Reply(*row[:2], governance.policy(self.db)[1]), lease, row[3] + 1

    def _check(self, owner, mid, lease, epoch, confirmed):
        with transaction(self.db):
            now = time.time()
            self._discard_stale(now)
            valid = self.db.execute(
                """SELECT 1 FROM deliveries WHERE id=? AND scope=? AND session=?
                   AND lease=? AND state='SENDING' AND due>?""",
                (mid, *owner, lease, now),
            ).fetchone()
            # Preserve confirmed progress even if a stop arrived during the request.
            if valid and not confirmed:
                governance.require_active(self.db, epoch)
        if not valid:
            raise PermissionError('回复已撤销或发送租约失效')

    def _finish(self, mid, lease, receipt, error, attempt):
        state = 'ACKED' if receipt else 'RETRY'
        due = 0 if receipt else time.time() + min(300, 2 ** min(9, attempt - 1))
        with transaction(self.db):
            if not receipt:
                self._discard_stale(time.time())
            if not receipt and attempt >= 5:
                state = 'FAILED'
            return (
                self.db.execute(
                    """UPDATE deliveries SET state=?,lease=NULL,due=?,receipt=?,error=?,
                body=CASE WHEN ? IS NULL THEN body ELSE '' END
                WHERE id=? AND lease=? AND state='SENDING'""",
                    (state, due, receipt, error, receipt, mid, lease),
                ).rowcount
                == 1
            )

    async def deliver(self, owner, send):
        claimed = self._claim(owner, time.time())
        if not claimed:
            return False
        reply, lease, attempt = claimed
        token = _permit.set(lambda confirmed: self._check(owner, reply.id, lease, reply.epoch, confirmed))
        try:
            check_delivery()
            receipt = await asyncio.wait_for(send(reply), timeout=30)
            if not isinstance(receipt, str) or not receipt.strip():
                raise ValueError('缺少平台回执')
        except (Exception, asyncio.CancelledError) as exc:
            self._finish(reply.id, lease, None, type(exc).__name__, attempt)
            if isinstance(exc, asyncio.CancelledError):
                raise
            return False
        finally:
            _permit.reset(token)
        return self._finish(reply.id, lease, receipt, None, attempt)
