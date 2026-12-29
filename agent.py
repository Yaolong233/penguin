"""Request handling and local conversation state."""
import diagnostics
import governance
import asyncio
from dataclasses import dataclass
import json
import sqlite3
import time
from typing import Literal
from uuid import uuid4
from weakref import WeakValueDictionary

from budget import ExecutionBudget, estimate_tokens
from recall import ToolRecall
from protection import Protection
from storage import open_database, transaction
from runtime import TOOL_ACCESS
from memory import MAX_TOKENS
from compaction import Compactor, load_checkpoint


@dataclass(frozen=True)
class MessageSource:
    channel: str
    user_id: str
    chat_id: str
    chat_type: str = 'private'
    account: str = ''

    def __post_init__(self):
        if not isinstance(self.account, str) or (self.account and not self.account.strip()):
            raise ValueError('渠道账号无效')
        for value in (self.channel, self.user_id, self.chat_id, self.chat_type):
            if not isinstance(value, str) or not value.strip():
                raise ValueError('消息来源信息不完整')


# Historical local principal. The transport never supplies this identity.
LOCAL_USER = MessageSource('cli', 'local', 'terminal')
CLI = LOCAL_USER


@dataclass(frozen=True)
class AgentRequest:
    content: str
    source: MessageSource
    session_id: str | None = None
    attachments: tuple = ()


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
    stop_reason: Literal['completed', 'budget_exhausted', 'loop_guard', 'waiting_user', 'partial', 'cancelled', 'error']
    usage: Usage


def tool_history(messages):
    """Allowlist replay fields and validate each batch independently."""
    history = []
    pending = set()
    for message in messages:
        role = message['role']
        if role == 'assistant' and not pending:
            calls = []
            for call in message['tool_calls']:
                identifier = call['id']
                if not isinstance(identifier, str) or not identifier or identifier in pending:
                    raise ValueError('历史工具调用 ID 无效或重复')
                pending.add(identifier)
                fn = call['function']
                calls.append(dict(id=identifier, type='function',
                                  function=dict(name=fn['name'], arguments=fn['arguments'])))
            if not calls:
                raise ValueError('历史工具调用为空')
            history.append(dict(role=role, content=message.get('content'), tool_calls=calls))
        elif role == 'tool' and message['tool_call_id'] in pending:
            identifier = message['tool_call_id']
            pending.remove(identifier)
            history.append(dict(role=role, tool_call_id=identifier, content=message['content']))
        else:
            raise ValueError('历史工具消息无法配对')
    if pending:
        raise ValueError('历史工具调用缺少结果')
    return history


class SessionManager:
    def __init__(self, path, workspace):
        self.root = str(workspace.root)
        self._events_changed = None
        self.db = open_database(path, events_changed=self._wake_readers)
        self._selected = {}

    def event_signal(self):
        # All subscribers share a one-shot signal. No reader can clear another's wakeup.
        if self._events_changed is None:
            self._events_changed = asyncio.Event()
        return self._events_changed

    def _wake_readers(self):
        if self._events_changed is not None:
            self._events_changed.set()
            self._events_changed = None

    def scope(self, source):
        # Legacy CLI turns use an absolute path. Other keys always start with '['.
        if source == LOCAL_USER:
            return self.root
        parts = [self.root, source.channel, source.user_id, source.chat_id, source.chat_type]
        if source.account:
            parts.append(source.account)
        return json.dumps(parts)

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
        # The database stores a restart preference, not a live cursor shared by all terminals.
        if scope not in self._selected:
            row = self.db.execute('SELECT name FROM sessions WHERE scope=? AND active=1',
                                  (scope,)).fetchone()
            if not row:
                with transaction(self.db):
                    self.db.execute("INSERT OR IGNORE INTO sessions(scope,name) VALUES(?,'main')", (scope,))
                    self.db.execute("""UPDATE sessions SET active=1 WHERE scope=? AND name='main'
                        AND NOT EXISTS(SELECT 1 FROM sessions WHERE scope=? AND active=1)""", (scope, scope))
                    row = self.db.execute('SELECT name FROM sessions WHERE scope=? AND active=1',
                                          (scope,)).fetchone()
            self._selected[scope] = row[0]
        return self._selected[scope]

    def create(self, source, name=None):
        name = uuid4().hex[:10] if name is None else name.strip()
        if not name or not name.isprintable():
            raise ValueError('请指定有效的会话名')
        scope = self.scope(source)
        with transaction(self.db):
            if not self.db.execute('INSERT OR IGNORE INTO sessions(scope,name) VALUES(?,?)',
                                   (scope, name)).rowcount:
                raise ValueError('该会话已存在，请用 /switch 切换')
            self._activate(scope, name)
        self._selected[scope] = name
        return name

    def _activate(self, scope, name):
        self.db.execute('UPDATE sessions SET active=(name=?) WHERE scope=?', (name, scope))

    def switch(self, source, name):
        self.resolve(source, name)
        with transaction(self.db):
            self._activate(self.scope(source), name)
        self._selected[self.scope(source)] = name
        return name

    def reset(self, source):
        name = self.resolve(source)
        with transaction(self.db):
            self.mark_reset(source, name)

    def mark_reset(self, source, name):
        # Caller owns the transaction, including any task archival.
        self.db.execute('''UPDATE sessions SET after_turn=(SELECT COALESCE(MAX(rowid),0)
                           FROM turns) WHERE scope=? AND name=?''', (self.scope(source), name))

    def history(self, source, session_id=None, *, full=False, limit=6, recall=None, after=0, turns=None, through=None):
        name = self.resolve(source, session_id)
        # Limit whole turns before expanding their exchanges. A call ID only
        # identifies a result inside its batch, not across requests.
        payload = 't.exchanges' if full else 'NULL'
        order = 'ASC' if limit == -1 else 'DESC'
        rows = self.db.execute(f"""
            SELECT t.q, t.a, {payload}, t.result_key, t.delivered, t.rowid, t.created_at FROM turns t JOIN sessions s
              ON t.root=s.scope AND t.name=s.name
            WHERE s.scope=? AND s.name=? AND t.rowid>s.after_turn AND t.rowid>? AND (? IS NULL OR t.rowid<=?)
            ORDER BY t.rowid {order} LIMIT ?
        """, (self.scope(source), name, after, through, through, limit))
        ordered = rows if limit == -1 else reversed(rows.fetchall())
        start = 0
        for question, answer, exchanges, key, delivered, seq, created in ordered:
            yield dict(role='user', content=question)
            if full:
                batch = tool_history(json.loads(exchanges))
                if turns is not None:
                    end = start + len(batch) + 2
                    turns.append((seq, start, end, bool(delivered or not batch), created))
                    start = end
                if recall is not None:
                    recall.track(key, batch, delivered)
                yield from batch
            yield dict(role='assistant', content=answer)

    def recent(self, source, session_id=None, *, full=False):
        return list(self.history(source, session_id, full=full))

    def lookup_result(self, source, name, key, index):
        row = self.db.execute("""
            SELECT t.exchanges FROM turns t JOIN sessions s ON t.root=s.scope AND t.name=s.name
            WHERE t.result_key=? AND s.scope=? AND s.name=? AND t.rowid>s.after_turn
        """, (key, self.scope(source), name)).fetchone()
        if not row or index < 0:
            raise ValueError
        message = json.loads(row[0])[index]
        if message['role'] != 'tool':
            raise ValueError
        return message['content']

    def save(self, source, name, question, answer, exchanges=(), *, delivered=False, accepted=(), result_key=None, commit=None):
        self.resolve(source, name)
        payload = json.dumps(tool_history(exchanges), ensure_ascii=False)
        with transaction(self.db):
            self.db.executemany('UPDATE turns SET delivered=1 WHERE root=? AND name=? AND result_key=?',
                                [(self.scope(source), name, key) for key in accepted])
            self.db.execute('INSERT INTO turns(root,name,q,a,exchanges,result_key,delivered,created_at) VALUES(?,?,?,?,?,?,?,?)',
                            (self.scope(source), name, question, answer, payload, result_key or uuid4().hex, delivered, time.time()))
            if commit:
                commit()


def source_is_foreground(run, request):
    return (request.source == LOCAL_USER and run.key == run.context_key
            and not run.manager.remote)


class Agent:
    def __init__(self, sessions, loop, builder, previews=None, *, memory=None,
                 extractor=None, team_factory=None, observer=None):
        self.memory = memory
        self.extractor = extractor
        self.team_factory = team_factory
        self.observer = observer
        self.previews = previews
        self.sessions = sessions
        self.loop = loop
        self.builder = builder
        self._locks = WeakValueDictionary()

    async def build_context(self, request, name, recall=None, recovery=None, budget=None, through=None):
        scope = self.sessions.scope(request.source)
        previous, summary = load_checkpoint(self.sessions.db, scope, name)
        if through is not None and previous > through:
            previous, summary = 0, {}
        turns = []
        history = list(self.sessions.history(request.source, name, full=True, recall=recall,
                                             limit=-1 if self.loop.context.window else 6,
                                             after=previous, turns=turns, through=through))
        window = self.loop.context.window
        protection = Protection(self.sessions.db, scope, name, window)
        protection.filter_summary(summary, protection.old)
        evidence = []
        context = await self.builder.build(request, name, history, summary, evidence, recovery)
        if window and context.skills and not context.skills.active:
            # Preserve unread evidence before spending the last tokens on optional discovery.
            base = estimate_tokens(dict(messages=context.messages, tools=self.loop.tools))
            if base * 1.1 >= window:
                context.skills.omitted = True
                context.sizes.pop('技能', None)
                context.messages[:] = context.render()
        if previous:
            available = protection.limit
            if window:
                base = estimate_tokens(dict(messages=context.messages, tools=self.loop.tools))
                available = (window - min(4096, window // 5)) / 1.1 - base - 64
            evidence.extend(protection.select(protection.old, previous, turns, history, available))
            if evidence:
                context.messages[:] = context.render()
                context.sizes['会话证据'] = estimate_tokens(evidence)
        if self.memory and request.source == LOCAL_USER and not request.attachments:
            # Load only after reserving room for the question, history, evidence and response.
            limit = MAX_TOKENS
            if window:
                used = estimate_tokens(dict(messages=context.messages, tools=self.loop.tools))
                limit = int((window - min(4096, window // 5)) / 1.1) - used - 64
            timeout = min(3, budget.remaining() / 4) if budget else 3
            await context.memory.attach(self.memory, request.content, limit, self.loop.trace, timeout)
            if context.memory.selected:
                context.messages[:] = context.render()
                context.sizes['长期记忆'] = estimate_tokens(context.memory.data())
        if recall is not None:
            recall.compactor = Compactor(self.sessions.db, scope, name, previous, summary, history, turns,
                                         protection, evidence)
        return context

    async def process(self, request, *, run=None):
        access = frozenset()
        if run and run.context_key[0] != request.source:
            raise ValueError('请求来源与任务不一致')
        if request.source == LOCAL_USER or (run and run.key[0] == LOCAL_USER):
            access = None
        elif run and run.key == run.context_key and request.source.chat_type == 'private':
            access = run.manager.grants.get(request.source, frozenset())
        if run and run.manager.remote:
            from sharing import select
            run.shared = select(run)
            if run.shared:
                access = frozenset()
        if run and run.attachments:
            access = frozenset()
            request = AgentRequest(request.content, request.source, request.session_id, tuple(run.attachments))
        root = (run.task, run.epoch) if run else (uuid4().hex, governance.policy(self.sessions.db)[1])
        execution = diagnostics.RUN.set(run.id if run else None)
        owner = governance.ROOT.set(root)
        token = TOOL_ACCESS.set(access)
        try:
            return await self._process(request, run=run)
        finally:
            TOOL_ACCESS.reset(token)
            governance.ROOT.reset(owner)
            diagnostics.RUN.reset(execution)

    async def _process(self, request, *, run):
        budget = ExecutionBudget(run.limits if run else self.loop.limits)
        if run:
            run.budget = budget
            if not run.attachments and self.team_factory and source_is_foreground(run, request):
                run.team = self.team_factory(run, self.loop)
        source = request.source
        name = None
        try:
            governance.require_active(self.sessions.db, governance.ROOT.get()[1])
            if not request.content.strip():
                raise ValueError('消息不能为空')
            name = self.sessions.resolve(source, request.session_id)
            # Keep history read, inference and save ordered within one conversation.
            lock = self._locks.setdefault((source, name), asyncio.Lock())
            async with lock:
                budget.started = time.monotonic()
                lookup = run.lookup if run else lambda key, i: self.sessions.lookup_result(source, name, key, i)
                recall = ToolRecall(lookup, self.previews)
                if run:
                    run.at('PREPARING')
                    with transaction(run.db):
                        run.db.execute('UPDATE task_runs SET result_key=? WHERE id=?',(recall.key,run.id))
                boundary = run.db.execute('SELECT last_turn FROM history_limits WHERE task=?',
                                          (run.task,)).fetchone() if run else None
                context = await self.build_context(request, name, recall, run.snapshot() if run else None,
                                                   budget, through=boundary[0] if boundary else None)
                if run:
                    diagnostics.context(run, len(context.memory.selected) if context.memory else 0)
                self.loop.trace(context.describe(self.loop.tools))
                recall.context = context
                result = await self.loop.run(context.messages, budget, recall=recall, run=run)
                if run:
                    # Close steering synchronously, before joining children yields control.
                    run.at('FINALIZING')
                    await run.join_children()
                text, reason = result.text, result.stop_reason
                if run:
                    run.check()
                if run and run.shared:
                    from sharing import stage
                    stage(run, result)
                elif run and reason == 'waiting_user':
                    from workflow import suspend
                    suspend(run, result)
                elif budget.iterations:
                    question = run.consumed if run else request.content
                    self.sessions.save(source, name, question,
                                       text, result.exchanges, commit=(lambda: run.completed(result)) if run else None,
                                       delivered=result.delivered, result_key=recall.key,
                                       accepted=recall.pending if result.delivered else ())
                    if not request.attachments and self.memory and source == LOCAL_USER and reason == 'completed' and result.delivered:
                        try:
                            context.memory.record_hits()
                            notice = self.memory.observe(name, question)
                        except (sqlite3.Error, ValueError):
                            notice = '记忆维护失败，本轮回答已保存。'
                        if notice:
                            self.loop.trace(notice)
                        if self.extractor:
                            self.extractor.submit(name, question, budget)
                elif run:
                    with transaction(run.db):
                        run.completed(result)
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
