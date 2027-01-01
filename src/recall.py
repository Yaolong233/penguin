"""Turn-local projection of durable tool history. Never rerun a historical call."""
import json
import math
from uuid import uuid4

from budget import estimate_tokens


def endpoints(text):
    return text[:160] + '\n…\n' + text[-120:]


def file_preview(text):
    lines = text.splitlines()
    numbered = [line.partition('| ')[0] for line in lines if line.partition('| ')[0].isdigit()]
    if not numbered:
        return endpoints(text)
    return f'{lines[0][:100]}，文件行 {numbered[0]}–{numbered[-1]}\n' + endpoints(text)[:250]


def search_preview(text):
    return f'返回 {len(text.splitlines())} 行，前几项\n' + '\n'.join(text.splitlines()[:5])[:280]


def page(text, *, start_line=1, end_line=None, query=None, offset=0, size=4000):
    """Line numbers refer to the original tool response, including its headers."""
    if type(start_line) is not int or start_line < 1:
        raise ValueError
    if end_line is not None and (type(end_line) is not int or end_line < start_line):
        raise ValueError
    if query is not None and (not isinstance(query, str) or not query.strip()):
        raise ValueError
    if type(offset) is not int or offset < 0:
        raise ValueError
    if query is not None or start_line != 1 or end_line is not None:
        lines = text.splitlines(keepends=True)
        if start_line > len(lines):
            raise ValueError
        selected = lines[start_line-1:end_line]
        if query is None:
            text = ''.join(selected)
        else:
            needle = query.casefold()
            text = ''.join(f'{i}| {line}' for i, line in enumerate(selected, start_line)
                           if needle in line.casefold())
            if not text:
                return '没有匹配的历史结果行。'
    if offset and offset >= len(text):
        raise ValueError
    if offset + size >= len(text):
        return text[offset:]
    return text[offset:offset+size] + f'\n[未完，保留相同查询条件并设置 offset={offset+size}]'


class ToolRecall:
    def __init__(self, lookup, previews=None):
        self.context = None
        self.compactor = None
        self.lookup = lookup
        self.key = uuid4().hex
        self.current = {}
        self.originals = {}
        self.previews = {'read_file': file_preview, 'find_files': search_preview, **(previews or {})}
        self.entries = []
        self.pending = []
        self.cursor = 0

    def remember(self, index, text, deduplicate):
        self.current[index] = text
        ref = f'{self.key}:{index}'
        if deduplicate and len(text) >= 512:
            original = self.originals.setdefault(text, ref)
            if original != ref:
                return original, f'[重复结果，内容相同。使用 recall_tool_result(id="{original}") 恢复原文]'
        return ref, text

    def track(self, key, exchanges, seen):
        if exchanges and not seen:
            self.pending.append(key)
        for index, message in enumerate(exchanges):
            if message['role'] == 'assistant':
                names = {c['id']: c['function']['name'] for c in message['tool_calls']}
            else:
                self.entries.append((message, names[message['tool_call_id']], f'{key}:{index}', seen))

    def project(self, messages, tools, window, scale, trace):
        context = self.context
        if self.compactor and self.compactor.changed:
            return context.render() + messages[len(context.messages):]
        if not window or not self.entries:
            return messages
        # Use the same prompt shape, safety margin and calibration as request().
        target = (.5 if self.compactor and self.compactor.idle else .8) * (window - min(4096, window // 5))
        projected = messages
        if self.cursor:
            projected = context.render() + messages[len(context.messages):]
        check_pressure = True
        while self.cursor < len(self.entries) - 5:
            if check_pressure:
                body = dict(messages=projected)
                if tools:
                    body['tools'] = tools
                if math.ceil(math.ceil(estimate_tokens(body) * scale) * 1.1) < target:
                    break
                check_pressure = False
            msg, name, ref, seen = self.entries[self.cursor]
            self.cursor += 1
            if not seen:
                continue
            original = msg['content']
            preview = self.previews.get(name, endpoints)(original)[:360]
            stub = f'[历史结果已收起，使用 recall_tool_result(id="{ref}") 恢复]\n{preview}'
            if not any(t['function']['name'] == 'recall_tool_result' for t in tools):
                stub = f'[历史结果已收起]\n{preview}'
            if estimate_tokens(stub) >= estimate_tokens(original):
                continue
            # This is a fresh, request-local copy loaded from SQLite.
            msg['content'] = stub
            projected = context.render() + messages[len(context.messages):]
            check_pressure = True
            trace(f'  收起 {name} · {ref} · {len(original)} → {len(stub)} 字符')
        return projected

    def read(self, arguments, messages, tools, window, scale, call_id):
        try:
            args = json.loads(arguments)
            key, index = args.pop('id').split(':')
            if not index.isascii() or not index.isdigit() or len(index) > 9:
                raise ValueError
            text = self.current[int(index)] if key == self.key else self.lookup(key, int(index))
            size = 4000
            while size:
                result = page(text, size=size, **args)
                candidate = [*messages, dict(role='tool', tool_call_id=call_id, content=result)]
                if not window or estimate_tokens(dict(messages=candidate, tools=tools)) * scale * 1.1 + 128 < window:
                    return result
                size //= 2
            return '工具失败：当前上下文空间不足，无法恢复。'
        except (ValueError, AttributeError, TypeError, KeyError, IndexError):
            return '工具失败：历史引用不可用或范围无效，请检查当前会话中的引用和参数。'
