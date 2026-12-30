"""Explicit local extensions. Only trusted code is supported, including parser workers."""

import asyncio
from contextlib import ExitStack, contextmanager, closing
from dataclasses import dataclass, field
import json
import os
from pathlib import Path
import re
import signal
import sys
from tempfile import TemporaryDirectory

from typing import Callable
from tool_registry import Tool, unique_object, file_identity as identity


@dataclass(frozen=True)
class Manifest:
    id: str
    version: str
    kind: str
    file: Path
    symbol: str
    requires: tuple
    suffix: str
    optional: bool
    issue: str = ''


def read_manifest(path):
    path = Path(path).expanduser()
    if not path.is_absolute() or not path.is_file() or path.stat().st_size > 65536:
        raise ValueError('清单需要 64 KiB 内的本地绝对路径')
    path = path.resolve()
    try:
        data = json.loads(path.read_text(encoding='utf8'), object_pairs_hook=unique_object)
        name, version, kind, api, entry = (
            data.pop(k) for k in ('id', 'version', 'kind', 'api_major', 'entry')
        )
        deps = data.pop('requires', [])
        caps = data.pop('requested_capabilities', [])
        suffix = data.pop('suffix', '')
        optional = data.pop('optional', False)
        if data or type(optional) != bool or type(api) != int or kind not in ('parser', 'tool', 'command'):
            raise ValueError
        if not re.fullmatch('[a-z][a-z0-9_.-]{0,63}', name) or not re.fullmatch(r'\d+\.\d+\.\d+', version):
            raise ValueError
        if (
            not isinstance(deps, list)
            or not all(isinstance(d, str) for d in deps)
            or len(set(deps)) != len(deps)
        ):
            raise ValueError
        if not re.fullmatch('[a-zA-Z_]\\w*:[a-zA-Z_]\\w*', entry):
            raise ValueError
        if kind == 'parser':
            if not re.fullmatch(r'\.[a-z][a-z0-9]{0,15}', suffix) or suffix in {
                '.pdf',
                '.png',
                '.jpeg',
                '.jpg',
                '.md',
                '.txt',
                '.markdown',
            }:
                raise ValueError
            if caps != ['attachment.read_selected']:
                raise ValueError
        elif kind == 'command':
            if suffix or caps != ['terminal.command']:
                raise ValueError
        elif suffix != '' or caps != []:
            raise ValueError
    except (TypeError, KeyError, ValueError, RecursionError, AttributeError) as exc:
        raise ValueError(f'插件清单无效：{path.name}') from exc
    module, symbol = entry.split(':')
    file = path.parent / (module + '.py')
    if file.is_symlink() or file.resolve().parent != path.parent:
        raise ValueError('插件入口须为清单同目录的普通文件')
    issue = 'API 不兼容' if api != 1 else '' if file.is_file() else '入口缺失'
    return Manifest(name, version, kind, file, symbol, tuple(deps), suffix, optional, issue)


class Catalog:
    def __init__(self, paths, enabled, disabled, legacy=()):
        self.items = {}
        self.order = []
        self.status = {}
        blocked = {identity(p) for p in disabled}
        files = set()
        for path in paths:
            item = read_manifest(path)
            key = identity(item.file)
            if item.id in self.items or key in files:
                raise ValueError('插件 ID 或入口重复')
            files.add(key)
            self.items[item.id] = item
            if item.id in disabled or key in blocked or identity(path) in blocked:
                self.status[item.id] = '已禁用'
            elif item.id not in enabled:
                self.status[item.id] = item.issue or '未启用'
            else:
                self.status[item.id] = item.issue or '待装配'
        for path in legacy:
            key = identity(path)
            if key in files:
                raise ValueError('插件入口重复，不能与旧入口混用')
            files.add(key)
        if set(enabled) - self.items.keys():
            raise ValueError('启用了未声明的插件 ID')
        pending = set()
        done = set()
        suffixes = set()

        def visit(item):
            if item.id in pending:
                raise ValueError('插件依赖环')
            if item.id in done or self.status[item.id] != '待装配':
                return
            pending.add(item.id)
            for dep in item.requires:
                if dep in self.items:
                    visit(self.items[dep])
                if self.status.get(dep) != '待装配':
                    self.status[item.id] = '依赖不可用：' + dep
                    break
            pending.remove(item.id)
            done.add(item.id)
            if self.status[item.id] == '待装配':
                if item.suffix and item.suffix in suffixes:
                    raise ValueError('附件解析器后缀冲突')
                suffixes.add(item.suffix)
                self.order.append(item)

        for item in self.items.values():
            visit(item)
        self.enabled = tuple(dict.fromkeys(enabled))

    def describe(self):
        return (
            '\n'.join(f'{m.id} {m.version} · {m.kind} · {self.status[m.id]}' for m in self.items.values())
            or '未指定插件清单'
        )

    @contextmanager
    def start(self, *, parsers_only=False):
        for name in self.enabled:
            if self.status[name] not in ('待装配', '已禁用') and not self.items[name].optional:
                raise ValueError(f'{name}：{self.status[name]}')
        if parsers_only and any(m.kind != 'parser' for m in self.order):
            raise ValueError('私聊模式只允许启用附件解析器')
        with closing(Extensions()) as bundle:
            for name in self.enabled:
                if self.status[name] not in ('待装配', '已禁用'):
                    bundle.warnings.append(f'{name}：{self.status[name]}')
            for item in self.order:
                try:
                    if not all(dep in bundle.active for dep in item.requires):
                        raise ValueError('依赖启动失败')
                    bundle.add(item)
                except (Exception, SystemExit) as exc:
                    if not item.optional:
                        raise ValueError(f'{item.id} 启动失败：{type(exc).__name__}') from exc
                    bundle.warnings.append(f'{item.id} 不可用：{type(exc).__name__}')
            yield bundle


@dataclass
class Extensions:
    # Host-only factories. Untrusted manifests cannot replace identity or model transport.
    model_factory: Callable | None = None
    channel_factory: Callable | None = None
    tools: list = field(default_factory=list)
    parsers: dict = field(default_factory=dict)
    commands: dict = field(default_factory=dict)
    active: dict = field(default_factory=dict)
    warnings: list = field(default_factory=list)

    cleanup: ExitStack = field(default_factory=ExitStack)

    def bind(self, registry):
        self.cleanup.callback(registry.revoked.update, tuple(t.name for t in self.tools))

    def add(self, item):
        if item.file.is_symlink() or item.file.stat().st_size > 524288:
            raise ValueError('入口无效')
        code = item.file.read_bytes()
        compiled = compile(code, str(item.file), 'exec', dont_inherit=True)
        if item.kind == 'parser':
            self.parsers[item.suffix] = Parser(item, code)
        else:
            namespace = {'__file__': str(item.file), '__name__': item.id}
            exec(compiled, namespace)
            with ExitStack() as local:
                provided = local.enter_context(namespace[item.symbol]())
                if item.kind == 'command':
                    if not isinstance(provided, dict) or not provided or not all(
                        isinstance(k, str) and re.fullmatch('/[a-z][a-z0-9_-]{0,31}', k) and callable(v)
                        for k, v in provided.items()
                    ):
                        raise ValueError('终端命令无效')
                    if self.commands.keys() & provided.keys():
                        raise ValueError('插件命令重复')
                    self.commands.update(provided)
                else:
                    if not isinstance(provided, (list, tuple)) or not all(isinstance(t, Tool) for t in provided):
                        raise ValueError('工具列表无效')
                    self.tools.extend(provided)
                self.cleanup.callback(local.pop_all().close)
        self.active[item.id] = item.version

    def close(self):
        for parser in self.parsers.values():
            parser.closed = True
        self.active.clear()
        self.tools.clear()
        self.parsers.clear()
        self.commands.clear()
        self.cleanup.close()


# A worker contains failures and gets no credentials. This is not a security sandbox.
WORKER = """
import sys, resource, contextlib, os
resource.setrlimit(resource.RLIMIT_CPU,(4,4))
resource.setrlimit(resource.RLIMIT_CORE,(0,0))
source=sys.stdin.buffer.read(int(sys.argv[1]))
data=sys.stdin.buffer.read()
scope={'__name__':'parser_plugin'}
with open(os.devnull,'w') as sink, contextlib.redirect_stdout(sink):
    exec(compile(source,'<parser>','exec'),scope)
    value=scope[sys.argv[2]](data,24000)
if type(value) is not str or not value.strip() or len(value)>24000:
    sys.exit(2)
sys.stdout.buffer.write(value.encode())
"""


class Parser:
    timeout = 6

    def __init__(self, item, source):
        self.item = item
        self.source = source
        self.closed = False

    async def parse(self, data):
        if self.closed:
            raise ValueError('附件解析器已关闭')
        with TemporaryDirectory() as directory:
            worker = await asyncio.create_subprocess_exec(
                sys.executable,
                '-I',
                '-S',
                '-B',
                '-c',
                WORKER,
                str(len(self.source)),
                self.item.symbol,
                cwd=directory,
                env={},
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL,
                start_new_session=True,
            )
            try:
                result, _ = await asyncio.wait_for(worker.communicate(self.source + data), self.timeout)
            except asyncio.TimeoutError:
                raise ValueError('附件解析超时') from None
            finally:
                if worker.returncode is None:
                    try:
                        os.killpg(worker.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    await worker.wait()
        if worker.returncode or not result or self.closed:
            raise ValueError('附件解析失败，未取得有效摘录')
        return result.decode('utf8')
