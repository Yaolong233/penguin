"""Local fixed reminders. No model, channel or tool execution in the scheduler."""

import governance
import asyncio
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
import re
import time
from uuid import uuid4
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from storage import transaction


def wall_time(local, zone):
    # fold=0 selects the first occurrence. A nonexistent wall minute rolls forward.
    for _ in range(1441):
        stamp = int(local.replace(tzinfo=zone, fold=0).timestamp())
        if datetime.fromtimestamp(stamp, zone).replace(tzinfo=None) == local:
            return stamp
        local += timedelta(minutes=1)
    raise ValueError('当地时间不可用')


@dataclass(frozen=True)
class Rule:
    id: str
    revision: int
    state: str
    text: str
    frequency: str
    start: str
    zone: str
    slot: int = 0
    due: int | None = None

    def at(self, index):
        local = datetime.fromisoformat(self.start)
        tz = ZoneInfo(self.zone)
        if self.frequency == 'once' and index:
            return None
        if self.frequency.startswith('every:'):
            return wall_time(local, tz) + index * int(self.frequency[6:]) * 60
        return wall_time(local + timedelta(days=index * (7 if self.frequency == 'weekly' else 1)), tz)

    def advance(self, now):
        """Latest slot at or before now, and first strictly future slot."""
        if self.frequency == 'once':
            return 0, None
        if self.frequency.startswith('every:'):
            slot = int((now - self.at(0)) // (int(self.frequency[6:]) * 60))
        else:
            today = datetime.fromtimestamp(now, ZoneInfo(self.zone)).date()
            days = (today - datetime.fromisoformat(self.start).date()).days
            slot = days // (7 if self.frequency == 'weekly' else 1)
            while slot > 0 and self.at(slot) > now:
                slot -= 1
        return slot, self.at(slot + 1)

    def describe(self):
        desc = {'once': '一次', 'daily': '每天', 'weekly': '每周'}.get(
            self.frequency, f'每 {self.frequency[6:]} 分钟'
        )
        when = (
            datetime.fromtimestamp(self.due, ZoneInfo(self.zone)).strftime('%Y-%m-%d %H:%M %z')
            if self.due
            else '无'
        )
        return f'{self.id} · {self.state} · {desc} · {self.text} · 下次 {when} {self.zone}'


COLUMNS = 'id,revision,state,body,frequency,start,zone,slot,due'


class Reminders:
    def __init__(self, db, scope, clock=time.time):
        self.db, self.scope, self.clock = db, scope, clock

    def get(self, uid):
        row = self.db.execute(
            f'SELECT {COLUMNS} FROM schedules WHERE scope=? AND id=?', (self.scope, uid)
        ).fetchone()
        if not row:
            raise ValueError('本工作区没有该提醒')
        return Rule(*row)

    def prepare(self, action, uid='', frequency='', start='', zone='', text=''):
        """Freeze the exact rule shown to the user. Approval never follows a new revision."""
        from tool_registry import PreparedChange

        now = self.clock()
        old = None if action == 'create' else self.get(uid)
        if action == 'create':
            if uid or not text.strip() or len(text) > 400 or not text.isprintable():
                raise ValueError('新建提醒需要 1–400 字的单行正文，不填 ID')
            rule = Rule(uuid4().hex[:12], 1, 'ACTIVE', text, frequency, start, zone)
        else:
            if text or old.state not in ('ACTIVE', 'PAUSED'):
                raise ValueError('只能调整有效提醒，正文不可修改')
            rule = replace(old, revision=old.revision + 1)
            if action == 'move':
                rule = replace(rule, start=start, zone=zone, frequency=frequency, slot=0)
            elif start or zone or frequency:
                raise ValueError('仅改期时可提供时间')
            elif action == 'cancel':
                rule = replace(rule, state='CANCELLED', due=None)
            elif action == 'pause' and old.state == 'ACTIVE':
                rule = replace(rule, state='PAUSED', due=None)
            elif action == 'resume' and old.state == 'PAUSED':
                slot = 0
                if rule.at(0) <= now:
                    slot = rule.advance(now)[0] + 1
                rule = replace(rule, state='ACTIVE', slot=slot, due=rule.at(slot))
                if not rule.due:
                    raise ValueError('原时间已过，请先改期')
            else:
                raise ValueError('操作或提醒状态无效')
        if action in ('create', 'move'):
            if frequency not in ('once', 'daily', 'weekly') and not (
                re.fullmatch(r'every:[1-9][0-9]{0,5}', frequency) and 15 <= int(frequency[6:]) <= 525600
            ):
                raise ValueError('频率为 once、daily、weekly 或 every:分钟数（15–525600）')
            if not re.fullmatch(r'\d{4}-\d\d-\d\dT\d\d:\d\d', start) or not 1970 <= int(start[:4]) <= 9900:
                raise ValueError('时间格式为 YYYY-MM-DDTHH:MM')
            try:
                due = rule.at(0)
            except (ValueError, ZoneInfoNotFoundError, OSError) as exc:
                raise ValueError('请核对日期及 IANA 时区') from exc
            if due <= now:
                raise ValueError('请选择未来的时间')
            rule = replace(rule, due=due if rule.state == 'ACTIVE' else None)
        preview = (
            rule.describe() + '\n仅本工作区 /inbox，需运行 --scheduler。触发不读文件、不调用模型、不外发。'
        )
        if action == 'move':
            preview += f'\n改期至 {start} {zone}，保持原启停状态。'
        if action in ('pause', 'cancel'):
            preview += '已入箱的记录保留。'
        elif rule.frequency == 'once':
            preview += '离线超过 24 小时仅归档。'
        else:
            preview += '持续至取消，离线只补最近一次。'

        async def commit():
            with transaction(self.db, immediate=True):
                if old and self.get(uid) != old:
                    return '工具失败：提醒已变化，请重新查看'
                if rule.due and rule.due <= self.clock():
                    return '工具失败：时间已过，请重新选择'
                values = (
                    rule.revision,
                    rule.state,
                    rule.text,
                    rule.frequency,
                    rule.start,
                    rule.zone,
                    rule.slot,
                    rule.due,
                    self.scope,
                    rule.id,
                )
                if old:
                    self.db.execute(
                        """UPDATE schedules SET revision=?,state=?,body=?,frequency=?,start=?,zone=?,slot=?,due=?
                        WHERE scope=? AND id=?""",
                        values,
                    )
                else:
                    self.db.execute(
                        """INSERT INTO schedules(revision,state,body,frequency,start,zone,slot,due,scope,id)
                        VALUES(?,?,?,?,?,?,?,?,?,?)""",
                        values,
                    )
            return '已保存 · ' + preview

        return PreparedChange(preview, commit)

    def tick(self):
        notifications = []
        with transaction(self.db, immediate=True):
            if governance.policy(self.db)[0]:
                return []
            now = int(self.clock())
            self.db.execute('INSERT OR REPLACE INTO scheduler_heartbeat VALUES(?,?)', (self.scope, now))
            rows = self.db.execute(
                f"""SELECT {COLUMNS} FROM schedules WHERE scope=? AND state='ACTIVE'
                AND due<=? ORDER BY due,id LIMIT 100""",
                (self.scope, now),
            ).fetchall()
            for row in rows:
                rule = Rule(*row)
                slot, next_due = rule.advance(now)
                due = rule.at(slot)
                missed = slot - rule.slot
                archived = rule.frequency == 'once' and now - due > 86400
                self.db.execute(
                    """INSERT INTO reminder_inbox(id,scope,schedule,revision,due,created,body,zone,skipped,archived)
                    VALUES(?,?,?,?,?,?,?,?,?,?)""",
                    (
                        uuid4().hex,
                        self.scope,
                        rule.id,
                        rule.revision,
                        due,
                        now,
                        rule.text,
                        rule.zone,
                        missed,
                        archived,
                    ),
                )
                self.db.execute(
                    """UPDATE schedules SET state=?,due=?,slot=? WHERE id=?""",
                    ('ACTIVE' if next_due else 'DONE', next_due, slot + 1, rule.id),
                )
                if not archived:
                    notifications.append(rule.id)
        return notifications

    def inbox(self, offset=0):
        rows = self.db.execute(
            """SELECT schedule,due,created,body,zone,skipped,archived FROM reminder_inbox
            WHERE scope=? ORDER BY rowid DESC LIMIT 30 OFFSET ?""",
            (self.scope, offset),
        )
        lines = []
        for uid, due, created, body, zone, skipped, archived in rows:
            at = datetime.fromtimestamp(due, ZoneInfo(zone)).strftime('%Y-%m-%d %H:%M')
            note = (
                '逾期归档'
                if archived
                else f'迟到 {(created - due) // 60} 分钟'
                if created - due >= 60
                else '已入箱'
            )
            if skipped:
                note += f'，跳过 {skipped} 次'
            lines.append(f'{at} {zone} · {uid} · {note} · {body}')
        return '\n'.join(lines) or '暂无提醒记录'

    def status(self, *, details=True):
        now = self.clock()
        row = self.db.execute('SELECT beat FROM scheduler_heartbeat WHERE scope=?', (self.scope,)).fetchone()
        age = int(now - row[0]) if row else None
        beat = '近期无心跳' if age is None or not 0 <= age <= 20 else f'{age} 秒前有心跳'
        missed = self.db.execute(
            'SELECT coalesce(sum(skipped+archived),0) FROM reminder_inbox WHERE scope=?', (self.scope,)
        ).fetchone()[0]
        lines = [f'本机收件箱 · {beat} · 已跳过或归档 {missed} 次 · 无系统推送']
        upcoming = []
        for row in self.db.execute(
            f"""SELECT {COLUMNS} FROM schedules WHERE scope=? AND state IN ('ACTIVE','PAUSED')
            ORDER BY due IS NULL,due,id""",
            (self.scope,),
        ):
            rule = Rule(*row)
            if details:
                lines.append(rule.describe())
            if rule.due:
                for i in range(rule.slot, rule.slot + 3):
                    stamp = rule.at(i)
                    if stamp is not None:
                        upcoming.append((stamp, rule.id, rule.zone))
        for stamp, uid, zone in sorted(upcoming)[:3]:
            at = datetime.fromtimestamp(stamp, ZoneInfo(zone))
            lines.append(f'计划触发 {uid} · {at:%Y-%m-%d %H:%M} {zone}')
        return '\n'.join(lines)


async def serve(store):
    print(store.status(details=False), flush=True)
    starting = True
    while True:
        for uid in store.tick():
            print(f'提醒 {uid} 已入箱。', flush=True)
        if starting:
            print('调度器运行中，Ctrl+C 停止。到期正文请在同工作区用 /inbox 查看。', flush=True)
            starting = False
        await asyncio.sleep(5)


class ReminderCommands:
    def __init__(self, sessions):
        self.store = Reminders(sessions.db, sessions.root)
        self.pending = None

    async def execute(self, command, arg):
        if command == '/schedules':
            return self.store.status()
        if command == '/inbox':
            if arg and not re.fullmatch('[0-9]{1,8}', arg):
                raise ValueError('请用 /inbox [跳过条数]')
            return self.store.inbox(int(arg or 0))
        parts = arg.split()
        if not parts:
            return '/remind once|daily|weekly|every:60 YYYY-MM-DDTHH:MM Asia/Shanghai 正文'
        action = parts[0]
        if action == 'confirm':
            if not self.pending or parts[1:] != [self.pending[0]] or time.monotonic() > self.pending[1]:
                raise ValueError('预览已过期或编号不正确')
            change = self.pending[2]
            self.pending = None
            return await change.commit()
        self.pending = None
        if action in ('cancel', 'pause', 'resume') and len(parts) == 2:
            change = self.store.prepare(action, parts[1])
        elif action == 'move' and len(parts) == 5:
            change = self.store.prepare(*parts)
        elif action in ('move', 'cancel', 'pause', 'resume'):
            raise ValueError('改期用 /remind move 编号 频率 时间 时区，暂停、恢复或取消只需编号')
        elif len(parts) >= 4:
            change = self.store.prepare('create', '', *arg.split(None, 3))
            if action == 'once':
                return await change.commit()
        else:
            raise ValueError('用 /remind 查看格式，或 /remind pause|resume|cancel 编号')
        code = uuid4().hex[:8]
        self.pending = (code, time.monotonic() + 120, change)
        return change.preview + f'\n尚未执行，120 秒内输入 /remind confirm {code} 确认。'


def reminder_tools(sessions):
    from agent import CLI
    from loop_guard import ToolPolicy
    from runtime import CURRENT_RUN
    from tool_registry import Tool

    class LocalTool(Tool):
        def available(self):
            run = CURRENT_RUN.get()
            return bool(run and run.key == run.context_key and run.key[0] == CLI)

    store = Reminders(sessions.db, sessions.root)

    async def prepare(action, uid='', frequency='', start='', zone='', text=''):
        return store.prepare(action, uid, frequency, start, zone, text)

    async def schedules():
        return store.status()

    return [
        LocalTool(
            'list_reminders',
            '列出本工作区的本机提醒及调度器状态。',
            schedules,
            {},
            policy=ToolPolicy(deduplicate=False, safe_retry=True),
        ),
        LocalTool(
            'manage_reminder',
            '仅管理本机提醒，需用户审批。action=create 填 text、start（YYYY-MM-DDTHH:MM）、zone（IANA 时区）、frequency（once、daily、weekly 或 every:分钟数，最短15）。时间不明确先询问。pause/resume/cancel 只需 uid，move 需 uid、start、zone、frequency。只能投递到本机 /inbox，需运行 --scheduler。',
            prepare,
            {key: 'string' for key in ('action', 'uid', 'frequency', 'start', 'zone', 'text')},
            ('action',),
            staged=True,
        ),
    ]
