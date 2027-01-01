"""Approved, non-interactive local commands for macOS and Linux."""

import asyncio
import os
from pathlib import Path
import re
import selectors
import shlex
import signal
import stat
import subprocess
import sys
import threading
import time

from file_tools import allowed
from loop_guard import ToolPolicy
from runtime import CURRENT_RUN
from tool_registry import PreparedChange, Tool


OUTPUT_LIMIT = 16000
GIT_FLAGS = {
    'status': {'-s', '--short', '-b', '--branch', '--porcelain'},
    'diff': {'--stat', '--name-only', '--name-status', '--cached', '--staged', '--check'},
    'log': {'--oneline', '--stat', '--graph', '--decorate'},
}


def checked_path(root, relative, *, script=False):
    path = Path(relative)
    if path.is_absolute() or not relative or not relative.isprintable():
        raise ValueError('需要工作区内的相对路径')
    target = root
    for part in path.parts:
        target /= part
        if not allowed(part) or target.is_symlink():
            raise ValueError('不允许隐藏路径、上级路径或符号链接')
    if target.resolve(strict=True) != target:
        raise ValueError('路径已发生变化')
    info = target.stat()
    if script:
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or target.suffix != '.py':
            raise ValueError('请指定普通 Python 文件')
        return target, (info.st_dev, info.st_ino, info.st_ctime_ns, info.st_mtime_ns)
    if not stat.S_ISDIR(info.st_mode):
        raise ValueError('工作目录不存在')
    return target, (info.st_dev, info.st_ino)


def plan(root, command, cwd):
    directory, identity = checked_path(root, cwd)
    if not command.isprintable() or any(c in command for c in '|;&<>$' + chr(96)):
        raise ValueError('不支持控制字符、命令组合、变量展开或重定向')
    parts = shlex.split(command)
    if not parts:
        raise ValueError('命令为空')
    program, *args = parts
    if program == 'pwd' and not args:
        return directory, identity, ['/bin/pwd'], '显示工作目录'
    if program == 'git' and args and args[0] in GIT_FLAGS:
        action, *flags = args
        if any(
            flag not in GIT_FLAGS[action] and not (action == 'log' and re.fullmatch(r'-[1-9][0-9]?', flag))
            for flag in flags
        ):
            raise ValueError('不支持该 Git 参数')
        if action == 'log' and not any(re.fullmatch(r'-[0-9]+', flag) for flag in flags):
            flags.append('-10')
        git = [
            '/usr/bin/git',
            '--no-pager',
            '--no-optional-locks',
            '-c',
            'core.fsmonitor=false',
            '-c',
            'core.hooksPath=/dev/null',
            action,
        ]
        if action in ('diff', 'log'):
            git.extend(['--no-ext-diff', '--no-textconv'])
        return directory, identity, [*git, *flags], '查询 Git，仓库配置可能执行代码'
    if program in ('python', 'python3') and args:
        python = [sys.executable, '-B', '-E', '-s']
        if args[:2] in (['-m', 'unittest'], ['-m', 'pytest']):
            for arg in args[2:]:
                if arg in ('-q', '-v', '-x', '-f', 'discover', '-s', '-p', '-t'):
                    continue
                if not re.fullmatch(r'[\w][\w./:*-]*', arg) or '..' in arg.split('/'):
                    raise ValueError('测试参数仅支持本地测试名、相对路径及常用开关')
        else:
            if args[0].startswith('-') or not args[0].endswith('.py'):
                raise ValueError('请指定工作区内的 .py 脚本，不支持解释器选项')
            script, version = checked_path(directory, args[0], script=True)
            identity = (identity, version)
            args[0] = str(script)
        return (
            directory,
            identity,
            [*python, *args],
            '执行项目代码，可读写工作区外文件或联网，请仅批准可信代码',
        )
    raise ValueError('仅支持 pwd、git status/diff/log、python3 脚本或 -m unittest/pytest')


class Output:
    def __init__(self):
        self.head = bytearray()
        self.tail = bytearray()
        self.total = 0

    def append(self, chunk):
        self.total += len(chunk)
        take = OUTPUT_LIMIT // 2 - len(self.head)
        self.head.extend(chunk[:take])
        self.tail.extend(chunk[take:])
        del self.tail[: max(0, len(self.tail) - OUTPUT_LIMIT // 2)]

    def text(self):
        omitted = self.total - len(self.head) - len(self.tail)
        gap = f'\n[省略 {omitted} 字节]\n'.encode() if omitted else b''
        raw = (self.head + gap + self.tail).decode('utf-8', 'replace')
        return ''.join(c for c in raw if c.isprintable() or c in '\n\t')


def stop_group(proc):
    # Descendants can still own the output pipe after the leader has exited.
    try:
        os.killpg(proc.pid, signal.SIGTERM)
        until = time.monotonic() + 0.5
        while time.monotonic() < until:
            proc.poll()
            os.killpg(proc.pid, 0)
            time.sleep(0.02)
        os.killpg(proc.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    finally:
        # Always reap the leader, even if the process-group probe failed.
        if proc.poll() is None:
            proc.kill()
        proc.wait()


def execute(directory, argv, deadline, cancel):
    env = {
        'PATH': '/usr/bin:/bin',
        'LANG': 'en_US.UTF-8',
        'GIT_TERMINAL_PROMPT': '0',
        'GIT_CONFIG_NOSYSTEM': '1',
        'GIT_CONFIG_GLOBAL': os.devnull,
        'GIT_CEILING_DIRECTORIES': str(directory.parent),
    }
    if cancel.is_set() or time.monotonic() >= deadline:
        return '工具失败：命令未启动，时间已用完或任务已取消。'
    out = Output()
    try:
        proc = subprocess.Popen(
            argv,
            cwd=directory,
            env=env,
            start_new_session=True,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            bufsize=0,
        )
    except OSError as exc:
        return f'工具失败：无法启动程序（{type(exc).__name__}）。'
    timed_out = False
    with proc.stdout, selectors.DefaultSelector() as selector:
        try:
            os.set_blocking(proc.stdout.fileno(), False)
            selector.register(proc.stdout, selectors.EVENT_READ)
            while not cancel.is_set():
                if proc.poll() is not None:
                    break
                if time.monotonic() >= deadline:
                    timed_out = True
                    break
                if selector.select(0.05):
                    chunk = os.read(proc.stdout.fileno(), 65536)
                    if chunk:
                        out.append(chunk)
                    else:
                        selector.unregister(proc.stdout)
        finally:
            stop_group(proc)
        # Drain only the buffered remainder. A detached process may keep the pipe open.
        for _ in range(32):
            chunk = proc.stdout.read(65536)
            if not chunk:
                break
            out.append(chunk)
    if timed_out:
        status = '工具失败：命令超时，已停止进程组。可能有部分更改，先核对再操作。'
    else:
        status = ('工具失败：' if proc.returncode else '') + f'退出码 {proc.returncode}'
    return status + '\n' + out.text()


def command_tool(root):
    async def prepare(command, cwd='.', timeout=30):  # noqa: ASYNC109 - Public tool schema names this argument timeout.
        if not 1 <= timeout <= 300:
            raise ValueError('timeout 需在 1 到 300 秒之间')
        original = plan(root, command, cwd)
        directory, _, argv, risk = original
        preview = f'{risk}\n目录 {directory}\n执行 {shlex.join(argv)}\n最长 {timeout} 秒，输出会发给模型'

        async def commit():
            try:
                if plan(root, command, cwd) != original:
                    raise ValueError
            except (OSError, ValueError):
                return '工具失败：工作目录或脚本已变化，未执行。'
            run = CURRENT_RUN.get()
            deadline = time.monotonic() + min(timeout, run.budget.remaining())
            cancel = threading.Event()
            worker = asyncio.create_task(asyncio.to_thread(execute, directory, argv, deadline, cancel))
            try:
                return await asyncio.shield(worker)
            except asyncio.CancelledError:
                cancel.set()
                while not worker.done():
                    try:
                        await asyncio.shield(worker)
                    except asyncio.CancelledError:
                        continue
                raise

        return PreparedChange(preview, commit)

    return Tool(
        'run_command',
        '单条本地命令，支持 pwd、git status/diff/log、python3 相对脚本或 -m unittest/pytest。cwd 为工作区相对目录，timeout 默认 30 秒，最多 300 秒。不支持 Shell 语法。',
        prepare,
        {'command': 'string', 'cwd': 'string', 'timeout': 'integer'},
        ('command',),
        ToolPolicy(
            side_effect=True, cancellable=True, deduplicate=False, changed_resources=lambda *_: ('workspace',)
        ),
        staged=True,
    )
