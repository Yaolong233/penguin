"""Request handling and local conversation state."""
import asyncio
from dataclasses import dataclass
import json
import sqlite3
import time
from typing import Literal
from uuid import uuid4
from weakref import WeakValueDictionary

from budget import ExecutionBudget


@dataclass(frozen=True)
class MessageSource:
    channel: str
    user_id: str
    chat_id: str
    chat_type: str = 'private'

    def __post_init__(self):
        for value in (self.channel, self.user_id, self.chat_id, self.chat_type):
            if not isinstance(value, str) or not value.strip():
                raise ValueError('消息来源信息不完整')


CLI = MessageSource('cli', 'local', 'terminal')


@dataclass(frozen=True)
class AgentRequest:
    content: str
    source: MessageSource
    session_id: str | None = None


@dataclass(frozen=True)
class Usage:
    model_calls: int
    tool_calls: int
    input_tokens: int | None
    output_tokens: int | None
    duration_ms: int
    iterations: int
    total_tokens: int
    estimated: bool
    incomplete: bool
    cached_tokens: int | None
    reasoning_tokens: int | None


@dataclass(frozen=True)
class AgentResponse:
    content: str
    session_id: str | None
    stop_reason: Literal['completed', 'budget_exhausted', 'cancelled', 'error']
    usage: Usage


class SessionManager:
    def __init__(self, path, workspace):
        self.root = str(workspace.root)
        self.db = sqlite3.connect(path)
        with self.db:
            self.db.execute('CREATE TABLE IF NOT EXISTS turns(root TEXT, name TEXT, q TEXT, a TEXT)')
            self.db.execute('''CREATE TABLE IF NOT EXISTS sessions(
                scope TEXT, name TEXT, active INTEGER DEFAULT 0, after_turn INTEGER DEFAULT 0,
                PRIMARY KEY(scope, name))''')
            self.db.execute('''INSERT OR IGNORE INTO sessions(scope,name)
                               SELECT DISTINCT root,name FROM turns WHERE root=?''', (self.root,))

    def scope(self, source):
        # Legacy CLI turns use an absolute path. Other keys always start with '['.
        if source == CLI:
            return self.root
        return json.dumps([self.root, source.channel, source.user_id, source.chat_id, source.chat_type])

    def list_sessions(self, source):
        rows = self.db.execute('SELECT name FROM sessions WHERE scope=? ORDER BY rowid',
                               (self.scope(source),))
        return [row[0] for row in rows]

    def resolve(self, source, session_id=None):
        scope = self.scope(source)
        if session_id is not None:
            if not self.db.execute('SELECT 1 FROM sessions WHERE scope=? AND name=?',
                                   (scope, session_id)).fetchone():
                raise ValueError('当前来源下没有这个会话')
            return session_id
        row = self.db.execute('SELECT name FROM sessions WHERE scope=? AND active=1',
                              (scope,)).fetchone()
        if row:
            return row[0]
        if 'main' in self.list_sessions(source):
            return self.switch(source, 'main')
        return self.create(source, 'main')

    def create(self, source, name=None):
        name = uuid4().hex[:10] if name is None else name.strip()
        if not name or not name.isprintable():
            raise ValueError('请指定有效的会话名')
        scope = self.scope(source)
        with self.db:
            if not self.db.execute('INSERT OR IGNORE INTO sessions(scope,name) VALUES(?,?)',
                                   (scope, name)).rowcount:
                raise ValueError('该会话已存在，请用 /switch 切换')
            self._activate(scope, name)
        return name

    def _activate(self, scope, name):
        self.db.execute('UPDATE sessions SET active=(name=?) WHERE scope=?', (name, scope))

    def switch(self, source, name):
        self.resolve(source, name)
        with self.db:
            self._activate(self.scope(source), name)
        return name

    def reset(self, source):
        name = self.resolve(source)
        with self.db:
            self.db.execute('''UPDATE sessions SET after_turn=(SELECT COALESCE(MAX(rowid),0)
                               FROM turns) WHERE scope=? AND name=?''', (self.scope(source), name))

    def recent(self, source, session_id=None):
        name = self.resolve(source, session_id)
        rows = self.db.execute('''SELECT t.q,t.a FROM turns t JOIN sessions s
            ON t.root=s.scope AND t.name=s.name WHERE s.scope=? AND s.name=?
            AND t.rowid>s.after_turn ORDER BY t.rowid DESC LIMIT 6''', (self.scope(source), name))
        return [dict(role=r, content=c) for q, a in reversed(rows.fetchall())
                for r, c in [('user', q), ('assistant', a)]]

    def save(self, source, name, question, answer):
        self.resolve(source, name)
        with self.db:
            self.db.execute('INSERT INTO turns VALUES(?,?,?,?)',
                            (self.scope(source), name, question, answer))


class Agent:
    def __init__(self, sessions, loop, builder):
        self.sessions = sessions
        self.loop = loop
        self.builder = builder
        self._locks = WeakValueDictionary()

    async def build_context(self, request, name):
        history = self.sessions.recent(request.source, name)
        return await self.builder.build(request, name, history)

    async def process(self, request):
        budget = ExecutionBudget(self.loop.limits)
        source = request.source
        name = None
        try:
            if not request.content.strip():
                raise ValueError('消息不能为空')
            name = self.sessions.resolve(source, request.session_id)
            # Keep history read, inference and save ordered within one conversation.
            lock = self._locks.setdefault((source, name), asyncio.Lock())
            async with lock:
                budget.started = time.monotonic()
                context = await self.build_context(request, name)
                self.loop.trace(context.describe(self.loop.tools))
                result = await self.loop.run(context.messages, budget)
                text, reason = result.text, result.stop_reason
                if budget.iterations:
                    self.sessions.save(source, name, request.content, text)
        except asyncio.CancelledError:
            text, reason = '本轮已取消，未保存。', 'cancelled'
        except (ValueError, OSError, KeyError, IndexError, TypeError, AttributeError,
                RuntimeError, sqlite3.Error) as exc:
            text, reason = f'本轮没有保存 · {exc}', 'error'
        tokens = budget.usage
        usage = Usage(
            model_calls=budget.models, tool_calls=budget.tools, iterations=budget.iterations,
            duration_ms=round((time.monotonic() - budget.started) * 1000),
            total_tokens=tokens.total, estimated=tokens.estimated, incomplete=tokens.incomplete,
            input_tokens=None if tokens.incomplete else tokens.input_tokens,
            output_tokens=None if tokens.incomplete else tokens.output_tokens,
            cached_tokens=None if tokens.incomplete else tokens.cached_tokens,
            reasoning_tokens=None if tokens.incomplete else tokens.reasoning_tokens,
        )
        return AgentResponse(text, name, reason, usage)
