"""Workspace text operations. No path supplied by a model is opened through a symlink."""

import asyncio
import codecs
from contextlib import contextmanager
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import stat
import time
from threading import Lock
from uuid import uuid4

from loop import invoke
from approvals import FileDiff, visible
from loop_guard import ToolPolicy
from run_journal import HISTORY
from runtime import CURRENT_RUN
from tool_registry import Tool, PreparedChange

EXT = {'.md', '.txt', '.py', '.js', '.ts', '.csv', '.rst', '.sql'}
LIMIT = 256 * 1024
WRITE_LOCK = Lock()
DIR = os.O_DIRECTORY | os.O_RDONLY | os.O_NOFOLLOW


def allowed(part):
    return not part.startswith('.') and part.casefold() not in {'node_modules', '__pycache__'}


@contextmanager
def parent(root, path):
    p = Path(path)
    if (
        not p.parts
        or p.is_absolute()
        or p.suffix.lower() not in EXT
        or not all(map(allowed, p.parts))
        or any(not c.isprintable() for c in path)
    ):
        raise ValueError('仅支持工作区内的非隐藏文本文件')
    fd = os.open(root, DIR)
    try:
        for part in p.parts[:-1]:
            new = os.open(part, DIR, dir_fd=fd)
            os.close(fd)
            fd = new
        yield fd, p.name
    finally:
        os.close(fd)


@dataclass(frozen=True)
class Version:
    data: bytes
    identity: tuple
    mode: int


def read_at(folder, name):
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=folder)
    try:
        f = os.fdopen(fd, 'rb', closefd=False)
        with f:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                raise ValueError('仅支持普通单链接文件')
            data = f.read(LIMIT + 1)
            if len(data) > LIMIT or b'\0' in data:
                raise ValueError('需要 256 KiB 以内的 UTF-8 文本')
            data.decode('utf-8-sig')
            return Version(
                data, (info.st_dev, info.st_ino, info.st_ctime_ns, info.st_mtime_ns), info.st_mode & 0o777
            )
    finally:
        os.close(fd)


def load(root, path):
    with parent(root, path) as (folder, name):
        return read_at(folder, name)


def search(root, query, path=''):
    if not query.strip() or '\n' in query or '\r' in query:
        return '工具失败：请输入单行非空关键词。'
    needle = query.casefold()
    hits = []
    scanned = skipped = 0
    for base, dirs, names in os.walk(root):
        dirs[:] = sorted(d for d in dirs if allowed(d))
        for name in sorted(names):
            if not allowed(name) or Path(name).suffix.lower() not in EXT:
                continue
            rel = str((Path(base) / name).relative_to(root))
            if path.casefold() not in rel.casefold() or not rel.isprintable():
                continue
            if scanned >= 300:
                return '\n'.join(hits + ['达到 300 个文件上限，请用 path 缩小范围。'])
            scanned += 1
            try:
                lines = load(root, rel).data.decode('utf-8-sig').splitlines()
            except (OSError, ValueError):
                skipped += 1
                continue
            for i, line in enumerate(lines, 1):
                pos = line.casefold().find(needle)
                if pos < 0:
                    continue
                start = max(0, pos - 60)
                hits.append(f'{rel}:{i} | ' + ('…' if start else '') + line[start : start + 220])
                if len(hits) >= 30 or sum(map(len, hits)) >= 4800:
                    return '\n'.join(hits + ['结果已截断，请缩小范围。'])
    return '\n'.join(hits + [f'扫描 {scanned} 个文件，跳过 {skipped} 个，匹配 {len(hits)} 行。'])


def publish(root, path, before, data, location):
    # Prepare and sync the entire replacement in the same directory before publishing.
    with WRITE_LOCK, parent(root, path) as (folder, name):
        st = os.fstat(folder)
        if (st.st_dev, st.st_ino) != location:
            return False
        temp = '.penguin-' + uuid4().hex
        fd = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=folder)
        try:
            with os.fdopen(fd, 'wb') as f:
                f.write(data)
                f.flush()
                if before is not None:
                    os.fchmod(f.fileno(), before.mode)
                os.fsync(f.fileno())
            if before is None:
                # link is exclusive: a new file arriving during review cannot be replaced.
                os.link(temp, name, src_dir_fd=folder, dst_dir_fd=folder, follow_symlinks=False)
            else:
                if read_at(folder, name) != before:
                    return False
                last = os.stat(name, dir_fd=folder, follow_symlinks=False)
                if (last.st_dev, last.st_ino, last.st_ctime_ns, last.st_mtime_ns) != before.identity:
                    return False
                os.replace(temp, name, src_dir_fd=folder, dst_dir_fd=folder)
                temp = None
            return True
        finally:
            if temp:
                os.unlink(temp, dir_fd=folder)


def file_diff(path, before, after):
    # Trim only identical whole lines, so newlines and trailing spaces remain visible.
    old = before.decode('utf-8-sig').splitlines(keepends=True)
    new = after.decode('utf-8-sig').splitlines(keepends=True)
    i = 0
    while i < min(len(old), len(new)) and old[i] == new[i]:
        i += 1
    end = 0
    while end < min(len(old), len(new)) - i and old[-end - 1] == new[-end - 1]:
        end += 1
    if len(old) + len(new) - 2 * (i + end) > 100:
        raise ValueError('变更超过 100 行，请拆分操作')

    def changed(values):
        # Keep line endings and invisible controls explicit in both API and terminal.
        return tuple(visible(json.dumps(line, ensure_ascii=False)) for line in values[i:len(values) - end])

    return FileDiff(visible(path), i + 1, len(before), len(after), changed(old), changed(new))


def preview(path, before, after):
    return file_diff(path, before, after).describe()


def digest(data):
    return hashlib.sha256(data).hexdigest()


class FileTools:
    def __init__(self, workspace, sessions):
        self.root = workspace.root
        self.db = sessions.db
    def tools(self):
        write = ToolPolicy(
            side_effect=True,
            deduplicate=False,
            changed_resources=lambda args, result: ('workspace', 'file:' + str(Path(args['path']))),
        )
        return [
            Tool(
                'search_text',
                '按关键词搜索文本内容，返回路径和行号。path 可选，为路径子串。',
                self.search,
                {'query': 'string', 'path': 'string'},
                ('query',),
                ToolPolicy(cancellable=True, safe_retry=True, resources=lambda _: ('workspace',)),
            ),
            Tool(
                'create_file',
                '在已有目录中新建 UTF-8 文本，禁止覆盖。',
                self.create,
                {'path': 'string', 'content': 'string'},
                ('path', 'content'),
                write,
                staged=True,
            ),
            Tool(
                'edit_file',
                '精确替换一次唯一匹配的非空 old 原文。new 可为空。',
                self.edit,
                {'path': 'string', 'old': 'string', 'new': 'string'},
                ('path', 'old', 'new'),
                write,
                staged=True,
            ),
            Tool(
                'restore_file',
                '用当前会话的备份编号恢复原路径，要求文件内容仍与改后版本一致。',
                self.restore,
                {'path': 'string', 'backup_id': 'string'},
                ('path', 'backup_id'),
                write,
                staged=True,
            ),
        ]

    def search(self, query, path=''):
        return search(self.root, query, path)

    async def create(self, path, content):
        with parent(self.root, path) as (folder, name):
            try:
                os.stat(name, dir_fd=folder, follow_symlinks=False)
            except FileNotFoundError:
                pass
            else:
                raise ValueError('目标已存在，禁止覆盖')
        return self.change(path, None, content.encode())

    async def edit(self, path, old, new):
        version = await asyncio.to_thread(load, self.root, path)
        prefix = codecs.BOM_UTF8 if version.data.startswith(codecs.BOM_UTF8) else b''
        text = version.data.decode('utf-8-sig')
        if '\r\n' in text and '\n' not in text.replace('\r\n', ''):
            old, new = (v.replace('\r\n', '\n').replace('\n', '\r\n') for v in (old, new))
        if not old or text.find(old) < 0 or text.find(old) != text.rfind(old):
            raise ValueError('原文必须非空且恰好匹配一次，请先读取文件并提供更多上下文')
        return self.change(path, version, prefix + text.replace(old, new, 1).encode())

    async def restore(self, path, backup_id):
        run = CURRENT_RUN.get()
        row = self.db.execute(
            """SELECT b.original,b.after_hash FROM file_backups b
             WHERE b.id=? AND b.path=? AND b.scope=? AND b.session=? AND b.archived=0""",
            (backup_id, path, *run.manager.owner(run.key)),
        ).fetchone()
        if not row:
            raise ValueError('本会话没有该路径的备份')
        version = await asyncio.to_thread(load, self.root, path)
        if digest(version.data) != row[1]:
            raise ValueError('文件已改变，请先核对，未恢复')
        return self.change(path, version, row[0])

    def change(self, path, version, data):
        if len(data) > LIMIT or b'\0' in data:
            raise ValueError('需要 256 KiB 以内的 UTF-8 文本')
        if version and data == version.data:
            raise ValueError('没有实际变化')
        with parent(self.root, path) as (folder, _):
            st = os.fstat(folder)
            location = (st.st_dev, st.st_ino)

        async def commit():
            run = CURRENT_RUN.get()
            backup = ''
            with self.db:
                if not self.db.execute(
                    "SELECT 1 FROM operations WHERE id=? AND run_id=? AND state='RUNNING'",
                    (run.current_op, run.id),
                ).fetchone():
                    raise ValueError('写入操作未被本次执行领取')
                self.db.execute('INSERT INTO operation_intents VALUES(?,?,?,?)',
                                (run.current_op, path, digest(data), digest(version.data) if version else None))
                if version:
                    key = uuid4().hex[:16]
                    self.db.execute(
                        '''INSERT INTO file_backups(id,op,scope,session,path,original,after_hash,created)
                           VALUES(?,?,?,?,?,?,?,?)''',
                        (key, run.current_op, *run.manager.owner(run.key), path,
                         version.data, digest(data), time.time()),
                    )
                    backup = f' · 备份 {key}'
            try:
                written = await invoke(publish, self.root, path, version, data, location)
            except (FileExistsError, FileNotFoundError, ValueError):
                written = False
            if written:
                observed = await invoke(load, self.root, path)
                if observed.data != data:
                    raise RuntimeError('写入后文件已改变')
                return f'已写入 {path} · {len(data)} 字节' + backup
            if version:
                with self.db:
                    self.db.execute('DELETE FROM file_backups WHERE id=?', (key,))
            return '工具失败：文件已变化，未执行写入，请重新核对。'

        diff = file_diff(path, version.data if version else b'', data)
        return PreparedChange(diff.describe(), commit, diff)


def backups(manager, key):
    rows = manager.db.execute(
        """SELECT b.id,b.path,b.created FROM file_backups b
        WHERE b.scope=? AND b.session=? AND b.archived=0 ORDER BY b.rowid DESC LIMIT 30""",
        manager.owner(key),
    )
    return (
        '\n'.join(
            f'{time.strftime("%m-%d %H:%M", time.localtime(at))} · {bid} · {path}' for bid, path, at in rows
        )
        or '本会话暂无备份。'
    )


def reconcile(manager, uid):
    """Confirm current bytes only. Never replay a write or infer who wrote it."""
    registry = manager.agent.loop.execute
    rows = manager.db.execute(
        HISTORY + """SELECT o.id,o.name,i.path,i.expected FROM operations o
           JOIN operation_intents i ON i.op=o.id
           WHERE o.run_id IN history AND o.state='UNKNOWN'""", (uid,)
    ).fetchall()
    for op, name, path, expected in rows:
        if not registry.allowed(name) or not registry.allowed('read_file') or 'read_file' in registry.reviewed:
            continue
        try:
            if digest(load(Path(manager.sessions.root), path).data) != expected:
                continue
        except (ValueError, OSError):
            continue
        with manager.db:
            manager.db.execute(
                """UPDATE operations SET state='SUCCEEDED',result=? WHERE id=? AND state='UNKNOWN'""",
                (f'核对时 {path} 内容符合预期，无法确认写入者，请勿重写。', op),
            )
