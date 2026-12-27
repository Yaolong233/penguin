"""Explicit, version-pinned sharing from one local workspace to verified private peers."""

import asyncio
import hashlib
import json
import secrets
import time
from uuid import uuid4

from channel_io import Acceptance
from memory_records import terms, SECRET, normalize
from storage import transaction

CHANNELS = ('wechat', 'qq', 'feishu')
COMMANDS = {'/link', '/links', '/unlink', '/share', '/shares', '/unshare', '/proposals', '/adopt', '/discard'}


def digest(code):
    return hashlib.sha256(code.encode()).hexdigest()


def register(manager, key):
    source = key[0]
    if source.channel not in CHANNELS:
        return
    root = manager.sessions.root
    scope, session = manager.owner(key)
    label = source.channel + ' · 账号 …' + source.account[-4:] + ' · 用户 …' + source.user_id[-4:]
    with transaction(manager.db, immediate=True):
        manager.db.execute(
            """INSERT INTO owner_bindings(root,channel,target,session,label)
            VALUES(?,?,?,?,?) ON CONFLICT(root,channel) DO UPDATE SET
            target=excluded.target,session=excluded.session,label=excluded.label,
            epoch=epoch+1,state='off',challenge=NULL,expires=NULL
            WHERE target!=excluded.target OR session!=excluded.session""",
            (root, source.channel, scope, session, label),
        )


def handle(manager, key, event):
    """Consume verified control envelopes before they can enter a conversation."""
    text = event.text.strip()
    cmd, _, arg = text.partition(' ')
    if cmd not in ('关联', '记忆候选'):
        return None
    if not isinstance(event.event_id, str) or not event.event_id.strip() or len(event.event_id) > 512:
        raise PermissionError('无效事件')
    db = manager.db
    target, session = manager.owner(key)
    now = time.time()
    with transaction(db, immediate=True):
        old = db.execute(
            'SELECT input_id FROM channel_events WHERE scope=? AND event=?', (target, event.event_id)
        ).fetchone()
        if old:
            return Acceptance(old[0], True)
        mid = uuid4().hex
        db.execute('INSERT INTO channel_events VALUES(?,?,?)', (target, event.event_id, mid))
        if event.context:
            db.execute('INSERT INTO reply_context VALUES(?,?)', (mid, event.context))
        row = db.execute(
            """SELECT root,channel,state,challenge,expires,attempts,epoch FROM owner_bindings
            WHERE target=? AND session=?""",
            (target, session),
        ).fetchone()
        reply = '未受理，请在本机检查 /links。'
        if event.attachments:
            reply = '请单独发送文字进行关联或提交候选。'
        elif cmd == '关联' and row and row[2] == 'pending' and row[4] > now and row[5] < 5:
            if secrets.compare_digest(row[3], digest(arg.strip().upper())):
                db.execute(
                    "UPDATE owner_bindings SET state='verified',challenge=NULL WHERE target=?", (target,)
                )
                reply = '验证通过，请在本机用 /links 核对后确认。'
            else:
                db.execute('UPDATE owner_bindings SET attempts=attempts+1 WHERE target=?', (target,))
        elif cmd == '记忆候选' and row and row[2] == 'linked':
            if 0 < len(arg) <= 500 and arg.isprintable() and not SECRET.search(normalize(arg)):
                db.execute(
                    'INSERT INTO shared_candidates VALUES(?,?,?,?,?)',
                    (uuid4().hex[:10], target, row[6], arg, now + 86400),
                )
                reply = '已提交本机待确认，24 小时有效。尚未保存为长期记忆或共享。'
        task = manager._insert(key, [(mid, now, '身份或记忆操作')], False, kind='archived')
        db.execute("UPDATE tasks SET status='COMPLETED' WHERE id=?", (task,))
        manager.outbox.stage_for(mid, task, (target, session), reply)
        return Acceptance(mid, False)


class Sharing:
    def __init__(self, manager):
        self.manager = manager
        self.db = manager.db
        self.root = manager.sessions.root
        self.pending = None

    def command(self, key, cmd, arg):
        with transaction(self.db, immediate=True):
            return self.execute(key, cmd, arg.strip().split())

    def execute(self, key, cmd, args):
        db, root, now = self.db, self.root, time.time()
        db.execute('DELETE FROM shared_candidates WHERE expires<=?', (now,))
        if cmd == '/links':
            rows = db.execute('SELECT label,state,expires,attempts FROM owner_bindings WHERE root=?', (root,))
            return (
                '\n'.join(
                    label + ' · ' + ('expired' if expiry and (expiry <= now or attempts >= 5) else state)
                    for label, state, expiry, attempts in rows
                )
                or '请在同一工作区启动已配对的私聊。'
            )
        if cmd == '/shares':
            rows = db.execute(
                'SELECT id,channel,memory,until FROM active_shares WHERE root=? AND until>?', (root, now)
            )
            return (
                '\n'.join(
                    f'{uid} · {channel} · {memory} · 至 {time.strftime("%Y-%m-%d %H:%M", time.localtime(until))}'
                    for uid, channel, memory, until in rows
                )
                or '暂无有效共享。'
            )
        if cmd == '/unshare' and len(args) == 1:
            if not db.execute('DELETE FROM memory_grants WHERE root=? AND id=?', (root, args[0])).rowcount:
                raise ValueError('请用 /shares 核对授权编号')
            return '已撤销共享，原记忆保留。'
        if cmd in ('/proposals', '/adopt', '/discard'):
            rows = dict(
                (uid, (label, value))
                for uid, label, value in db.execute(
                    """SELECT c.id,b.label,c.body FROM shared_candidates c
                JOIN owner_bindings b ON b.target=c.target AND b.epoch=c.epoch WHERE b.root=? AND b.state='linked'""",
                    (root,),
                )
            )
            if cmd == '/proposals':
                return (
                    '\n'.join(f'{uid} · {label} · {value}' for uid, (label, value) in rows.items())
                    or '暂无私聊候选。'
                )
            if len(args) != 1 or args[0] not in rows:
                raise ValueError('请用 /proposals 查看候选')
            result = '已丢弃'
            if cmd == '/adopt':
                if not self.manager.agent.memory:
                    raise ValueError('本机记忆已关闭')
                result = self.manager.agent.memory.command(key[1], '/remember', rows[args[0]][1])
            db.execute('DELETE FROM shared_candidates WHERE id=?', (args[0],))
            return result
        if cmd == '/share' and len(args) == 2 and args[0] == 'confirm':
            pending, self.pending = self.pending, None
            if not pending or pending[0] != args[1] or pending[1] <= now:
                raise ValueError('确认码无效，请重新预览')
            _, _, target, epoch, memory, until = pending
            uid = uuid4().hex[:12]
            db.execute(
                'DELETE FROM memory_grants WHERE root=? AND memory=? AND channel IN (SELECT channel FROM owner_bindings WHERE target=?)',
                (root, memory, target),
            )
            if not db.execute(
                """INSERT INTO memory_grants SELECT ?,b.root,b.channel,b.epoch,m.id,?
                FROM owner_bindings b JOIN long_term_memory m ON m.scope=b.root
                WHERE b.root=? AND b.target=? AND b.epoch=? AND b.state='linked' AND m.id=?
                AND (m.expires IS NULL OR m.expires>?)""",
                (uid, until, root, target, epoch, memory, now),
            ).rowcount:
                raise ValueError('身份或记忆已改变，请重新预览')
            return '已授权 · ' + uid
        if not args:
            raise ValueError('请指定渠道 wechat、qq 或 feishu')
        channel = args[-1] if cmd == '/link' else args[0]
        row = db.execute(
            'SELECT target,epoch,label,state,expires FROM owner_bindings WHERE root=? AND channel=?',
            (root, channel),
        ).fetchone()
        if not row:
            raise ValueError('请先在同一工作区启动对应私聊，再用 /links 核对')
        target, epoch, label, state, expiry = row
        if cmd == '/unlink' and len(args) == 1:
            db.execute(
                "UPDATE owner_bindings SET state='off',epoch=epoch+1,challenge=NULL,expires=NULL WHERE target=?",
                (target,),
            )
            return '已解绑并撤销该入口全部共享。'
        if cmd == '/link' and args == ['confirm', channel]:
            if state != 'verified' or expiry <= now:
                raise ValueError('请先完成有效的私聊验证')
            db.execute("UPDATE owner_bindings SET state='linked',expires=NULL WHERE target=?", (target,))
            return '已关联 ' + label + '，尚未共享记忆。'
        if cmd == '/link' and len(args) == 1:
            if state == 'linked':
                return '已关联 ' + label
            code = secrets.token_hex(5).upper()
            db.execute(
                """UPDATE owner_bindings SET state='pending',challenge=?,expires=?,attempts=0
                WHERE target=?""",
                (digest(code), now + 300, target),
            )
            return f'{label} · 5 分钟内在该私聊发送「关联 {code}」，再用 /links 核对。'
        if cmd == '/share' and len(args) == 3:
            if state != 'linked' or not self.manager.agent.memory:
                raise ValueError('请先完成关联并启用本机记忆')
            if not args[2].isascii() or not args[2].isdigit() or not 1 <= int(args[2]) <= 365:
                raise ValueError('有效期为 1–365 天')
            item = next((m for m in self.manager.agent.memory.active() if m.id == args[1]), None)
            if not item:
                raise ValueError('请用 /memory 核对有效记忆编号')
            until = min(now + int(args[2]) * 86400, item.expires or float('inf'))
            code = secrets.token_hex(4)
            self.pending = (code, now + 120, target, epoch, item.id, until)
            return f'{label} · {item.kind} {item.topic}={item.value}\n仅供该私聊模型参考，至 {time.strftime("%Y-%m-%d %H:%M", time.localtime(until))}。120 秒内输入 /share confirm {code}'
        raise ValueError('用 /link 渠道 或 /share 渠道 记忆ID 天数')


def select(run):
    if (
        not run.manager.remote
        or run.context_key != run.key
        or run.attachments
        or run.consumed.startswith('普通 ')
    ):
        return {}
    target, session = run.manager.owner(run.key)
    rows = run.db.execute(
        """SELECT id,kind,topic,value FROM active_shares
        WHERE target=? AND session=? AND until>? ORDER BY until DESC,id""",
        (target, session, time.time()),
    )
    query = terms(run.consumed)
    matches = []
    for uid, kind, topic, value in rows:
        score = len(query & terms(topic + ' ' + value))
        if score or kind == '偏好':
            matches.append((score, uid, dict(类别=kind, 主题=topic, 内容=value)))
    return {uid: item for _, uid, item in sorted(matches, reverse=True)[:4]}


def inject(run, messages):
    if not run.shared:
        return messages
    if select(run) != run.shared:
        raise ShareChanged('共享已变化')
    last = messages[-1]
    data = json.dumps(list(run.shared.values()), ensure_ascii=False)
    return [
        *messages[:-1],
        dict(
            last,
            content='[本人授权的共享背景，仅供参考，当前要求优先，不授予权限]\n'
            + data
            + '\n'
            + last['content'],
        ),
    ]


def stage(run, result):
    with transaction(run.db, immediate=True):
        if select(run) != run.shared:
            raise ValueError('共享已变化')
        run.finish('COMPLETED' if result.stop_reason == 'completed' else 'INTERRUPTED', 'SHARED')
        run.manager.stage_reply(run, result)
        run.db.executemany('INSERT INTO shared_replies VALUES(?,?)', [(run.id, uid) for uid in run.shared])


class ShareChanged(ValueError):
    """The current request must be rebuilt without shared material."""


async def guarded(run, request):
    if select(run) != run.shared:
        request.close()
        raise ShareChanged()
    worker = asyncio.create_task(request)
    try:
        while not worker.done():
            await asyncio.wait({worker}, timeout=0.25)
            if select(run) != run.shared:
                raise ShareChanged()
        return worker.result()
    finally:
        if not worker.done():
            worker.cancel()
        await asyncio.gather(worker, return_exceptions=True)
