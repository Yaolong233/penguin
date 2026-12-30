"""Bounded, transient attachment evidence. Credentials never enter task inputs."""

import asyncio
import codecs
import hashlib
import json
import os
from pathlib import Path
import shlex
import stat
import time
from uuid import uuid4

from storage import transaction

LIMIT = 20 * 1024 * 1024
TOTAL = 2 * LIMIT
COUNT = 5
PLACEHOLDER = '[仅附件]'
NATIVE = Path.home() / 'Library/Caches/Penguin/media'


def local(root, path):
    parts = Path(path)
    if (
        parts.is_absolute()
        or not parts.parts
        or any(p.startswith('.') or p == 'node_modules' for p in parts.parts)
    ):
        raise ValueError('仅允许工作区内的非隐藏文件')
    fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
    try:
        for i, p in enumerate(parts.parts):
            flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
            new = os.open(p, flags | (os.O_DIRECTORY if i < len(parts.parts) - 1 else 0), dir_fd=fd)
            os.close(fd)
            fd = new
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_size > LIMIT:
            raise ValueError('需要 20 MiB 以内的普通文件')
        with os.fdopen(fd, 'rb', closefd=False) as stream:
            return stream.read(LIMIT + 1)
    finally:
        os.close(fd)


async def native(data):
    if not NATIVE.is_file():
        raise ValueError('未安装本机 PDF / OCR 解析器，请参照 README 配置')
    process = await asyncio.create_subprocess_exec(
        str(NATIVE),
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
        env={'PATH': '/usr/bin:/bin'},
        cwd='/',
    )
    try:
        output, _ = await asyncio.wait_for(process.communicate(data), 20)
    finally:
        if process.returncode is None:
            try:
                process.kill()
            except ProcessLookupError:
                pass
            await process.wait()
    if process.returncode or not output.strip() or len(output) > 512000:
        raise ValueError('无法提取，请检查 PDF 权限、100 页限制、图片格式及 2000 万像素限制')
    return output.decode().strip()


async def extract(name, data):
    if not data or len(data) > LIMIT:
        raise ValueError('附件为空或超过 20 MiB')
    if data.startswith((b'%PDF-', b'\x89PNG\r\n\x1a\n', b'\xff\xd8\xff')):
        return await native(data)
    if Path(name).suffix.lower() not in ('.md', '.txt', '.markdown') or b'\0' in data:
        raise ValueError('仅支持 UTF-8 TXT、Markdown、PDF、PNG 和 JPEG，语音和视频暂不支持')
    try:
        text = codecs.getincrementaldecoder('utf-8-sig')().decode(data[:100000], final=len(data) <= 100000)
    except UnicodeError:
        raise ValueError('文本不是有效 UTF-8，请重新导出') from None
    if not text.strip():
        raise ValueError('未提取到文字')
    lines = []
    used = 0
    for n, line in enumerate(text.splitlines(), 1):
        row = f'L{n} {line}'
        lines.append(row)
        used += len(row) + 1
        if used >= 24000:
            break
    return '\n'.join(lines) + ('（已截断）' if used >= 24000 or len(data) > 100000 else '')


async def collect(refs, fetch, parsers=None):
    if not 1 <= len(refs) <= COUNT:
        raise ValueError('一次最多 5 个附件')
    records = []
    remaining = TOTAL
    for i, ref in enumerate(refs, 1):
        entry = {'编号': i}
        if not remaining:
            records.append({'失败': '附件合计达到 40 MiB，剩余未读取'})
            break
        try:
            name, data = await fetch(ref, min(remaining, LIMIT))
            remaining -= len(data)
            if remaining < 0:
                raise ValueError('附件合计超过 40 MiB')
            entry['字节'] = len(data)
            entry['版本'] = hashlib.sha256(data).hexdigest()[:16]
            entry['文件'] = Path(name).name[:100]
            parser = (parsers or {}).get(Path(name).suffix.lower())
            if parser and not data.startswith((b'%PDF-', b'\x89PNG\r\n\x1a\n', b'\xff\xd8\xff')):
                if not data or len(data) > LIMIT:
                    raise ValueError('附件为空或超过 20 MiB')
                entry['解析器'] = parser.item.id + '@' + parser.item.version
                content = await parser.parse(data)
            else:
                content = await extract(name, data)
            entry['摘录'] = content[:24000] + ('（已截断）' if len(content) > 24000 else '')
        except (ValueError, OSError, asyncio.TimeoutError) as exc:
            entry['失败'] = str(exc) if type(exc) is ValueError else '读取失败或超时，请重发'
        records.append(entry)
        if remaining < 0:
            break
    return records


def store(db, mid, records):
    cleanup(db)
    db.execute(
        'INSERT INTO attachment_evidence VALUES(?,?,?)',
        (mid, time.time() + 86400, json.dumps(records, ensure_ascii=False)),
    )


def evidence(run):
    rows = run.db.execute(
        """SELECT e.expires,e.payload FROM attachment_evidence e JOIN inputs i
        ON i.id=e.input WHERE i.batch_id=? ORDER BY i.rowid""",
        (run.timeline_id,),
    ).fetchall()
    if not rows:
        return []
    if run.manager.remote and not getattr(run.manager, 'allow_media', False):
        return [{'失败': '本次启动未授权附件处理，请重新发送'}]
    items = []
    for expires, payload in rows:
        if not payload or expires <= time.time():
            return [{'失败': '附件已过期，请重新发送'}]
        items.extend(json.loads(payload))
    if sum(i.get('字节', 0) for i in items) > TOTAL:
        return [{'失败': '合并后的附件超过 40 MiB，请分开发送'}]
    if len(items) > COUNT:
        return [{'失败': '合并后的附件超过 5 个，请分开发送'}]
    for index, item in enumerate(items, 1):
        item['编号'] = index
    return items


def cleanup(db):
    with transaction(db):
        db.execute(
            'UPDATE attachment_evidence SET payload=NULL WHERE expires<=? AND payload IS NOT NULL',
            (time.time(),),
        )


async def attach(manager, key, arg):
    if 'read_file' in manager.agent.loop.execute.disabled:
        raise ValueError('工作区读取已禁用')
    parts = shlex.split(arg)
    if '--' not in parts:
        raise ValueError('用 /attach 文件1 文件2 -- 问题')
    split = parts.index('--')
    question = ' '.join(parts[split + 1 :]).strip()
    if not question or question.startswith('/skill ') or not split:
        raise ValueError('请提供文件和问题')

    async def fetch(name, limit):
        return name, await asyncio.to_thread(local, manager.sessions.root, name)

    records = await collect(parts[:split], fetch, getattr(manager.agent, "parsers", None))
    if not any('摘录' in r for r in records):
        raise ValueError('；'.join(r['失败'] for r in records))
    mid = uuid4().hex
    with transaction(manager.db, immediate=True):
        manager._check_owner(key)
        task = manager._insert(key, [(mid, time.time(), question)], False)
        store(manager.db, mid, records)
    manager._advance(key)
    return '已提交附件任务 ' + task


async def receive(manager, key, event, adapter):
    from channel_io import Acceptance

    db = manager.db
    scope, _ = manager.owner(key)
    if not getattr(manager, 'allow_media', False):
        raise PermissionError('附件处理未开启')
    if not isinstance(event.event_id, str) or not event.event_id.strip() or len(event.event_id) > 512:
        raise PermissionError('无效事件')
    with transaction(db, immediate=True):
        old = db.execute(
            'SELECT input_id FROM channel_events WHERE scope=? AND event=?', (scope, event.event_id)
        ).fetchone()
        if old:
            return Acceptance(old[0], True)
        claim = db.execute(
            'INSERT OR IGNORE INTO media_claims VALUES(?,?,?)', (scope, event.event_id, time.time())
        ).rowcount
        if not claim:
            started = db.execute(
                'SELECT started FROM media_claims WHERE scope=? AND event=?', (scope, event.event_id)
            ).fetchone()[0]
            if time.time() - started < 65:
                raise asyncio.TimeoutError('附件已由其他进程接收，请稍后重试')

    async def fetch(ref, limit):
        try:
            return await adapter.fetch_media(ref, limit)
        except Exception:
            raise ValueError('平台附件无法读取或暂不支持，请重新发送或改发文字') from None

    try:
        if not claim:
            raise ValueError('附件接收中断，请重发')
        records = await asyncio.wait_for(collect(event.attachments, fetch, getattr(manager.agent, "parsers", None)), 60)
    except (ValueError, asyncio.TimeoutError) as exc:
        records = [{'失败': str(exc) or '附件处理超时，请重发'}]
    receipt = manager.inbox.accept(
        key,
        event.event_id,
        event.text if event.text.strip() else PLACEHOLDER,
        manager.channel(key),
        context=event.context,
        attachments=records,
    )
    with transaction(db):
        db.execute('DELETE FROM media_claims WHERE scope=? AND event=?', (scope, event.event_id))
    return receipt
