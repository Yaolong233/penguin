"""Explicit, process-local registration for trusted Python tools."""

from dataclasses import dataclass, replace
import approvals
import inspect
import json
import math
from pathlib import Path
import re
import runpy
from types import MappingProxyType

from loop_guard import ToolPolicy
from runtime import CURRENT_RUN, TOOL_ACCESS


TYPES = {'string': (str,), 'integer': (int,), 'number': (int, float), 'boolean': (bool,)}


def schema(name, description, fields, required):
    return dict(
        type='function',
        function=dict(
            name=name,
            description=description,
            parameters=dict(
                type='object',
                properties={k: dict(type=v) for k, v in fields.items()},
                required=list(required),
                additionalProperties=False,
            ),
        ),
    )


def unique_object(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError('重复参数')
    return result


@dataclass(frozen=True)
class ToolResult:
    """Explicit plugin outcome. Text remains the only payload exposed to the model."""
    text: str
    failed: bool = False

    def __post_init__(self):
        if not isinstance(self.text, str) or type(self.failed) is not bool:
            raise TypeError('工具返回值需要文本正文和布尔失败标志')

    @classmethod
    def adapt(cls, result):
        if isinstance(result, cls):
            return result
        if not isinstance(result, str):
            raise TypeError('工具必须返回字符串或 ToolResult')
        # Legacy handlers signal failure with this prefix.
        return cls(result, failed=result.startswith('工具失败'))


@dataclass(frozen=True)
class PreparedChange:
    preview: str
    commit: object
    file_diff: approvals.FileDiff | None = None


@dataclass(frozen=True)
class Tool:
    name: str
    description: str
    handler: object
    fields: dict
    required: tuple = ()
    policy: ToolPolicy = ToolPolicy(side_effect=True)
    contextual: bool = False
    staged: bool = False

    def __post_init__(self):
        if not isinstance(self.name, str) or not re.fullmatch(r'[a-zA-Z0-9_-]{1,64}', self.name):
            raise ValueError('工具名无效')
        if not isinstance(self.description, str) or not self.description.strip():
            raise ValueError(f'{self.name} 缺少说明')
        if (
            not callable(self.handler)
            or not isinstance(self.policy, ToolPolicy)
            or type(self.policy.side_effect) is not bool
            or (self.staged and not self.policy.side_effect)
        ):
            raise ValueError(f'{self.name} 执行函数或策略无效')
        if not isinstance(self.fields, (dict, MappingProxyType)) or any(
            not isinstance(k, str) or not k.isidentifier() or not isinstance(v, str) or v not in TYPES
            for k, v in self.fields.items()
        ):
            raise ValueError(f'{self.name} 参数定义无效')
        if (
            not isinstance(self.required, (list, tuple))
            or any(not isinstance(k, str) or k not in self.fields for k in self.required)
            or len(set(self.required)) != len(self.required)
        ):
            raise ValueError(f'{self.name} 必填参数无效')
        object.__setattr__(self, 'fields', MappingProxyType(dict(self.fields)))
        object.__setattr__(self, 'required', tuple(self.required))
        try:
            signature = inspect.signature(self.handler)
            for keys in (self.required, self.fields):
                signature.bind(*([None] if self.contextual else []), **dict.fromkeys(keys))
        except (TypeError, ValueError) as exc:
            raise ValueError(f'{self.name} 执行函数与参数定义不匹配') from exc

    def available(self):
        return True

    def schema(self):
        return schema(self.name, self.description, self.fields, self.required)

    def describe_parameters(self):
        return [f'  {k} ({v}) {"必填" if k in self.required else "可选"}' for k, v in self.fields.items()]

    def parse(self, raw):
        args = json.loads(raw, object_pairs_hook=unique_object)
        if (
            not isinstance(args, dict)
            or not args.keys() <= self.fields.keys()
            or not args.keys() >= set(self.required)
        ):
            raise ValueError
        for name, value in args.items():
            if type(value) not in TYPES[self.fields[name]] or (
                isinstance(value, float) and not math.isfinite(value)
            ):
                raise ValueError
        return args


def file_identity(path):
    path=Path(path).expanduser()
    if path.is_file():
        info=path.stat()
        return info.st_dev,info.st_ino
    return path.resolve()


def load_plugins(paths, *, disabled=()):
    blocked = {file_identity(p) for p in disabled}
    seen = set()
    for path in paths:
        file = Path(path).expanduser()
        identity = file_identity(file)
        if identity in blocked:
            continue
        if identity in seen:
            raise ValueError('重复的插件入口')
        seen.add(identity)
        if not file.is_absolute() or file.suffix != '.py' or not file.is_file():
            raise ValueError('工具插件必须指定现有 .py 文件的绝对路径')
        try:
            tools = runpy.run_path(str(file))['TOOLS']
        except Exception as exc:
            raise ValueError(f'加载插件 {file.name} 失败：{type(exc).__name__}') from exc
        if not isinstance(tools, (list, tuple)) or not all(isinstance(t, Tool) for t in tools):
            raise ValueError(f'{file.name} 必须导出 Tool 列表 TOOLS')
        yield from tools


@dataclass(frozen=True)
class CallContext:
    recall: object
    messages: list
    tools: list
    window: int | None
    scale: float
    trace: object
    identifier: str
    operation: str | None


class ToolRegistry:
    def __init__(self, tools, *, disabled=(), allow_effects=(), require_approval=(), policies=None):
        self.entries = {}
        self.revoked = set()
        for tool in tools:
            if tool.name in self.entries:
                raise ValueError(f'工具名重复：{tool.name}')
            if policies and tool.name in policies:
                tool = replace(tool, policy=policies[tool.name])
            self.entries[tool.name] = tool
        self.disabled = frozenset(disabled)
        self.granted = frozenset(allow_effects)
        self.reviewed = frozenset(require_approval) | {
            name for name, tool in self.entries.items() if tool.policy.side_effect
        }
        unknown = (self.disabled | self.granted | self.reviewed) - self.entries.keys()
        if unknown:
            raise ValueError('未知工具：' + ', '.join(sorted(unknown)))
        self.entries = MappingProxyType(self.entries)
        self.policies = {name: t.policy for name, t in self.entries.items()}

    def allowed(self, name):
        access = TOOL_ACCESS.get()
        if access is not None and (name not in access or name in self.reviewed):
            return False
        tool = self.entries.get(name)
        if not tool or name in self.revoked or name in self.disabled or not tool.available():
            return False
        run = CURRENT_RUN.get()
        if run and run.manager.remote and name not in run.manager.grants.get(run.key[0], ()):
            return False
        if run and run.narrowed and tool.policy.side_effect:
            return False
        background = run and run.context_key != run.key
        if name in self.reviewed and (background or (run and run.key[0].channel != 'cli')):
            return False
        return not tool.policy.side_effect or name in self.granted

    def schemas(self):
        run = CURRENT_RUN.get()
        blocked = run and run.review_blocked
        return [
            tool.schema()
            for name, tool in self.entries.items()
            if self.allowed(name) and not (blocked and name in self.reviewed)
        ]

    def describe(self, name=''):
        if name and name not in self.entries:
            raise ValueError('没有这个工具')
        lines = []
        for key, tool in self.entries.items():
            if name and name != key:
                continue
            state = '已禁用' if key in self.disabled else '未授权' if not self.allowed(key) else '已启用'
            if not tool.available():
                state = '不可用'
            risk = '有副作用，仅前台' if tool.policy.side_effect else '只读'
            if key in self.reviewed:
                risk += '，逐次审批'
            lines.append(f'{key} · {state} · {risk} · {tool.description}')
            if name:
                lines.extend(tool.describe_parameters())
        return '\n'.join(lines)

    async def dispatch(self, name, raw, context, invoke):
        run = CURRENT_RUN.get()
        op = context.operation
        if not self.allowed(name):
            if run:
                approvals.record(run, op, 'DENIED')
            return ToolResult('工具失败：工具未开放。', failed=True)
        tool = self.entries[name]
        try:
            params = tool.parse(raw)
        except (ValueError, TypeError, RecursionError):
            if run:
                approvals.record(run, op, 'INVALID')
            return ToolResult('工具失败：参数不符合工具定义，请检查必填项、类型和额外字段。', failed=True)
        authorization = run.authorization() if run else None
        change = None
        if name in self.reviewed:
            if not run or not op:
                return ToolResult('工具失败：缺少本地审批通道，未执行。', failed=True)
            if tool.staged:
                try:
                    change = await invoke(tool.handler, **params)
                    if not isinstance(change, PreparedChange):
                        raise TypeError
                except (OSError, ValueError, TypeError) as exc:
                    approvals.record(run, op, 'INVALID')
                    reason = str(exc) if type(exc) is ValueError else '请核对路径、权限及文本格式'
                    return ToolResult(f'工具失败：{reason}，未执行。', failed=True)
            decision = await approvals.request(
                run, op, tool, params, change.preview if change else '',
                file_diff=change.file_diff if change else None,
            )
            if decision != 'APPROVED':
                return ToolResult(f'工具失败：审批未通过（{decision}），操作未执行，请勿重试。', failed=True)
        elif run:
            approvals.record(run, op, 'AUTO')
        if run:
            run.check()
            if not self.allowed(name) or self.entries.get(name) is not tool or (name in self.reviewed and run.waiting):
                approvals.record(run, op, 'DENIED')
                return ToolResult('工具失败：授权已失效。', failed=True)
            run.start_tool(op, tool.policy, name=name, raw=raw, call_id=context.identifier,
                           authorization=authorization, decision='APPROVED' if name in self.reviewed else 'AUTO')
        try:
            args = (context,) if tool.contextual else ()
            if change:
                result = await invoke(change.commit)
            else:
                result = await invoke(tool.handler, *args, **params)
            return ToolResult.adapt(result)
        except Exception as exc:
            if tool.policy.side_effect:
                # Execution may already have changed external state. Keep the operation UNKNOWN.
                raise RuntimeError(f'{name} 结果未知，请核验后再操作。') from exc
            return ToolResult(f'工具失败：{type(exc).__name__}，请检查输入及可用资源。', failed=True)
