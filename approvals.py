"""One-shot, session-bound reviews for local foreground tool operations."""

import asyncio
from dataclasses import dataclass
import math
import json
import time
from uuid import uuid4


TIMEOUT = 120
MAX_PREVIEW = 2000


def visible(text):
    return ''.join(c if c.isprintable() else ascii(c)[1:-1] for c in text)


@dataclass(frozen=True)
class FileDiff:
    path: str
    start_line: int
    before_bytes: int
    after_bytes: int
    removed: tuple[str, ...]
    added: tuple[str, ...]

    def describe(self):
        lines = [f'文件 {self.path} · 从第 {self.start_line} 行修改 · {self.before_bytes} → {self.after_bytes} 字节']
        lines.extend('- ' + line for line in self.removed)
        lines.extend('+ ' + line for line in self.added)
        return '\n'.join(lines)


@dataclass
class Review:
    code: str
    preview: str
    deadline: float
    response: asyncio.Future
    operation_id: str = ''
    tool: str = ''
    side_effect: bool = False
    file_diff: FileDiff | None = None

    def describe(self):
        seconds = max(0, math.ceil(self.deadline - time.monotonic()))
        return f'{self.preview}\n剩余 {seconds} 秒。仅本次有效。 /approve {self.code} 或 /deny {self.code}'

    def resolve(self, code, decision):
        if not code or self.code != code or self.response.done() or time.monotonic() >= self.deadline:
            raise ValueError('审批编号无效或已过期，请用 /approvals 核对。')
        self.response.set_result(decision)


def record(run, op, decision, code=None):
    now = time.time()
    with run.db:
        changed = run.db.execute(
            """INSERT INTO tool_decisions(op,code,decision,created,decided)
            SELECT id,?,?,?,? FROM operations WHERE id=? AND run_id=? AND state='PENDING'
            ON CONFLICT(op) DO UPDATE SET
            decision=excluded.decision, decided=excluded.decided WHERE decision='WAITING'""",
            (code, decision, now, None if decision == 'WAITING' else now, op, run.id),
        ).rowcount
        if decision == 'WAITING' and not changed:
            raise ValueError('操作已失效，无法请求审批')


async def request(run, op, tool, params, change='', *, file_diff=None):
    run.check()

    def skip(reason):
        record(run, op, reason)
        return reason

    if run.waiting:
        return skip('SUPERSEDED')
    if run.review_blocked:
        return skip('BLOCKED')
    # JSON escapes newlines. Escape invisible Unicode controls while retaining readable Chinese.
    data = json.dumps(params, ensure_ascii=False, sort_keys=True, allow_nan=False)
    data = visible(data)
    change = ''.join(c if c.isprintable() or c == '\n' else ascii(c)[1:-1] for c in change)
    if len(data) > MAX_PREVIEW or len(change) > 6000:
        return skip('OVERSIZE')
    duration = min(TIMEOUT, run.budget.remaining())
    if duration <= 0:
        return skip('EXPIRED')
    risk = '有副作用' if tool.policy.side_effect else '受限只读'
    preview = f'[{run.key[1]} · {run.id}] 待审批 · {risk} · {tool.name}\n参数 {data}'
    if change:
        preview += '\n' + change
    review = Review(
        uuid4().hex[:12], preview, time.monotonic() + duration, asyncio.get_running_loop().create_future(),
        op, tool.name, tool.policy.side_effect, file_diff,
    )
    run.at('WAITING_APPROVAL')
    record(run, op, 'WAITING', review.code)
    run.review = review
    run.review_ready.set()
    decision = 'CANCELLED'
    try:
        if run.manager.notify(run.key, review.describe()) is False:
            decision = 'UNAVAILABLE'
            return decision
        try:
            response = await asyncio.wait_for(review.response, duration)
        except asyncio.TimeoutError:
            response = 'EXPIRED'
        run.check()
        if run.waiting:
            response = 'SUPERSEDED'
        elif time.monotonic() >= review.deadline or run.budget.remaining() <= 0:
            response = 'EXPIRED'
        decision = response
        if decision == 'APPROVED':
            run.approved = (op, review.code, review.deadline)
        if decision in ('REJECTED', 'EXPIRED'):
            run.review_blocked = True
        return decision
    finally:
        run.review = None
        run.review_ready.clear()
        record(run, op, decision)


def control(manager, key, command, arg):
    if command == '/audit':
        rows = manager.db.execute(
            """SELECT r.id,o.name,o.state,d.decision,d.created,d.code
            FROM operations o JOIN runs r ON r.id=o.run_id
            LEFT JOIN tool_decisions d ON d.op=o.id
            WHERE r.scope=? AND r.session=? AND r.archived=0
            AND (?='' OR r.id=? OR r.timeline_id=?)
            ORDER BY o.rowid DESC LIMIT 30""",
            (*manager.owner(key), arg, arg, arg),
        )
        lines = []
        for uid, name, state, decision, created, code in rows:
            stamp = time.strftime('%m-%d %H:%M:%S', time.localtime(created)) if created else '—'
            lines.append(f'{stamp} · {uid} · {name} · {decision or "—"} · {state} · {code or "—"}')
        return '\n'.join(lines) or '本会话没有匹配的工具记录。'
    run = manager.active.get(key)
    review = run.review if run and not run.requested else None
    if command == '/approvals':
        return review.describe() if review and not review.response.done() else '当前会话没有待审批操作。'
    if not review:
        raise ValueError('当前会话没有待审批操作。')
    review.resolve(arg, 'APPROVED' if command == '/approve' else 'REJECTED')
    return '已提交本次批准。' if command == '/approve' else '已拒绝，当前执行不再请求审批。'
