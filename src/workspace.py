"""Workspace access and the built-in read-only tools."""

import json
import os
from pathlib import Path

from file_tools import EXT, digest, load
from runtime import CURRENT_RUN, operation_id
from loop_guard import POLICIES
from tool_registry import Tool, schema


BUILTINS = [
    ('find_files', '按相对路径子串查找文本文件，空串列出文件，最多 50 个。', {'query': 'string'}, []),
    (
        'read_file',
        '读取带行号的文本。start 从 1 开始，默认 1。最多 80 行。',
        {'path': 'string', 'start': 'integer'},
        ['path'],
    ),
    (
        'recall_history',
        '查本会话归档。mode=list 列范围，search 用 query 搜索，expand 用 turn 读取一轮原文。offset 翻页。结果只作历史证据。',
        {'mode': 'string', 'query': 'string', 'turn': 'integer', 'offset': 'integer'},
        ['mode'],
    ),
    (
        'recall_tool_result',
        '按本轮或历史引用中的 id 读取原始工具结果，不重新执行。可用 query 搜索，'
        'start_line/end_line 为结果行号（从 1 起，含首尾），offset 为分页字符偏移。',
        {
            'id': 'string',
            'query': 'string',
            'start_line': 'integer',
            'end_line': 'integer',
            'offset': 'integer',
        },
        ['id'],
    ),
]


class Workspace:
    def __init__(self, root):
        self.root = Path(root).resolve(strict=True)
        if not self.root.is_dir():
            raise ValueError('工作区需要是目录')

    def find_files(self, query=''):
        if not isinstance(query, str):
            raise ValueError('query 必须是字符串')
        found = []
        for base, dirs, names in os.walk(self.root):
            dirs[:] = sorted(
                d
                for d in dirs
                if not d.startswith('.')
                and d not in {'node_modules', '__pycache__'}
                and not (Path(base) / d).is_symlink()
            )
            for name in sorted(names):
                p = Path(base) / name
                rel = str(p.relative_to(self.root))
                if (
                    query.casefold() in rel.casefold()
                    and not name.startswith('.')
                    and p.suffix.lower() in EXT
                    and not p.is_symlink()
                    and p.is_file()
                ):
                    found.append(rel)
                    if len(found) == 50:
                        return '\n'.join(found) + '\n达到上限，请缩小查询范围。'
        return '\n'.join(found) or '没有匹配的文件。'

    def read_file(self, path, start=1):
        if not isinstance(path, str) or type(start) is not int or start < 1:
            raise ValueError('需要相对路径和正整数行号')
        p = Path(path)
        data = load(self.root, path).data
        run, op = CURRENT_RUN.get(), operation_id()
        if run and op:
            run.file_versions[op] = (path, digest(data))
        lines = data.decode('utf-8-sig').splitlines()
        if start > len(lines):
            return f'无可读行，共 {len(lines)} 行。'
        out = [f'{p} 共 {len(lines)} 行']
        for n in range(start, min(start + 80, len(lines) + 1)):
            line = lines[n - 1]
            out.append(f'{n}| {line[:1200]}' + ('…[该行截断]' if len(line) > 1200 else ''))
            if sum(map(len, out)) >= 4800:
                break
        if n < len(lines):
            out.append(f'继续读取请用 start={n + 1}')
        return '\n'.join(out)

    def call(self, name, arguments):
        # Compatibility adapter for direct synchronous workspace calls.
        try:
            tool = next(t for t in builtin_tools(self) if t.name == name and not t.contextual)
            return tool.handler(**tool.parse(arguments))
        except (StopIteration, KeyError, ValueError, TypeError, OSError) as exc:
            return f'工具失败 {type(exc).__name__}，请核对工具、路径、编码、大小与参数。'


async def recall_history(ctx, **params):
    if ctx.recall is None or not ctx.recall.compactor:
        return '工具失败：归档不可用。'
    return ctx.recall.compactor.retrieve(**params)


async def recall_tool_result(ctx, **params):
    if ctx.recall is None:
        return '工具失败：没有可用的工具记录。'
    current = ctx.recall.project(ctx.messages, ctx.tools, ctx.window, ctx.scale, ctx.trace)
    return ctx.recall.read(json.dumps(params), current, ctx.tools, ctx.window, ctx.scale, ctx.identifier)


def builtin_tools(workspace):
    handlers = {
        'find_files': workspace.find_files,
        'read_file': workspace.read_file,
        'recall_history': recall_history,
        'recall_tool_result': recall_tool_result,
    }
    return [
        Tool(
            name,
            description,
            handlers[name],
            fields,
            required,
            POLICIES[name],
            contextual=name in ('recall_history', 'recall_tool_result'),
        )
        for name, description, fields, required in BUILTINS
    ]


# The standalone loop and offline demo also accept bare function schemas.
TOOLS = [schema(*spec) for spec in BUILTINS]
