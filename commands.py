"""Local assistant commands. Privileged operations are bound to the terminal identity."""

import asyncio
import json
import sqlite3

from agent import AgentRequest, CLI
from services import LocalService
from sharing import Sharing, COMMANDS as SHARE_COMMANDS
from compaction import load_checkpoint
import consolidation
from file_tools import backups
from memory import COMMANDS as MEMORY_COMMANDS, MAX_TOKENS, preview as recall_preview
from protection import records

TASK_COMMANDS = {
    '/plan', '/answer', '/change',
    '/status',
    '/pause',
    '/continue', '/retry-run',
    '/stop',
    '/cancel-agent',
    '/steer',
    '/queue',
    '/bg',
    '/jobs',
    '/result',
    '/approvals',
    '/approve',
    '/deny',
    '/audit', '/trace', '/usage', '/capabilities',
}
SESSION_COMMANDS = {'/context', '/constraints', '/summary', '/history', '/new', '/list', '/switch', '/reset'}


def show_history(sessions, detail, show):
    if detail not in ('', '--full'):
        raise ValueError('用法 /history [--full]')
    full = detail == '--full'
    for msg in sessions.history(CLI, full=full, limit=-1 if full else 6):
        if msg['role'] == 'tool':
            show(f'tool [{msg["tool_call_id"]}] › {msg["content"]}')
        elif msg.get('tool_calls'):
            if msg.get('content'):
                show('assistant › ' + msg['content'])
            for call in msg['tool_calls']:
                fn = call['function']
                show(f'assistant [{call["id"]}] › {fn["name"]} {fn["arguments"]}')
        else:
            show(msg['role'] + ' › ' + msg['content'])


class LocalCommands:
    def __init__(self, manager, workspace, servers, online, emit):
        self.manager = manager
        self.service = LocalService(manager, online=online)
        self.workspace = workspace
        self.servers = servers
        self.online = online
        self.emit = emit
        self.review = None
        self.reminders = None
        self.sharing = Sharing(manager)

    def startup(self, automatic=False):
        message = self.manager.startup(self.manager.key(CLI), self.online and automatic)
        if message:
            self.emit(message)

    async def close(self):
        if self.review and not self.review.done():
            self.review.cancel()
            await asyncio.gather(self.review, return_exceptions=True)

    async def _review(self, ids):
        agent = self.manager.agent
        try:
            self.emit(await consolidation.synthesize(agent.memory, agent.loop, ids))
        except (ValueError, sqlite3.Error) as exc:
            self.emit(f'整合建议未完成 · {exc}')

    async def _memory(self, key, cmd, arg):
        memory = self.manager.agent.memory
        if cmd == '/synthesize':
            if not self.online or not memory:
                self.emit('模型分析需要 --online 并启用长期记忆。')
            elif self.review and not self.review.done():
                self.emit('上一条整合建议仍在生成。')
            else:
                self.review = asyncio.create_task(self._review(arg))
        elif cmd == '/recall' and memory and memory.encoder:
            hits = await memory.search(arg.strip(), MAX_TOKENS, self.emit)
            self.emit(recall_preview(hits))
        else:
            self.emit(self.manager.control(key, cmd, arg))

    def _task(self, key, cmd, arg):
        requires_model = cmd in ('/answer', '/change', '/continue', '/retry-run', '/steer', '/bg') or (
            cmd == '/queue' and arg not in ('', 'clear')
        )
        if requires_model and not self.online:
            self.emit('执行任务需要 --online。')
        else:
            self.emit(self.manager.control(key, cmd, arg))

    def _skill(self, key, cmd, arg):
        library = self.manager.agent.builder.skills
        if not library:
            self.emit('技能已关闭。')
        elif cmd == '/skills':
            self.emit(library.describe())
        else:
            self.emit(library.command(self.manager, key, arg, self.online))

    async def _session(self, key, cmd, arg):
        manager, show = self.manager, self.emit
        agent, sessions = manager.agent, manager.sessions
        if cmd == '/context':
            preview = await agent.build_context(AgentRequest('', CLI), sessions.resolve(CLI))
            show(preview.describe(agent.loop.tools))
        elif cmd == '/constraints':
            items = records(sessions.db, sessions.scope(CLI), sessions.resolve(CLI), all_states=True)
            lines = [
                f'{i.id} P{i.priority} {i.status} {i.quote}'
                + (f' → {i.changed_by}' if i.changed_by else '')
                + (f' · 关联轮次 {i.related}' if i.related else '')
                for i in items
            ]
            show('\n'.join(lines) or '本会话尚无归档约束。')
        elif cmd == '/summary':
            _, state = load_checkpoint(sessions.db, sessions.scope(CLI), sessions.resolve(CLI))
            show(json.dumps(state, ensure_ascii=False, indent=2) if state else '本会话尚无历史摘要。')
        elif cmd == '/history':
            show_history(sessions, arg.strip(), show)
        elif cmd == '/new':
            show('新会话 ' + self.service.create_session(arg.strip() or None))
        elif cmd == '/list':
            current = self.service.current_session()
            for name in self.service.list_sessions():
                show(('* ' if name == current else '  ') + name)
        elif cmd == '/switch':
            show('当前会话 ' + self.service.switch_session(arg.strip()))
            self.startup()
        elif cmd == '/reset':
            manager.reset(key)
            show('已重置当前上下文，本地记录仍保留。')

    def _tools(self, key, cmd, arg):
        manager, show = self.manager, self.emit
        ws, servers, agent = self.workspace, self.servers, manager.agent
        if cmd == '/deliveries':
            rows = manager.outbox.outstanding(manager.owner(key))
            show(
                '\n'.join(f'{mid} · {state} · 已尝试 {count} 次' for mid, state, count in rows)
                or '当前会话没有待显示的回复。'
            )
        elif cmd == '/retry':
            if not manager.retry_local(key, arg.strip()):
                show('未能重新显示，请用 /deliveries 核对当前会话的回复 ID 和状态。')
        elif cmd == '/backups':
            show(backups(manager, key))
        elif cmd == '/mcp':
            show('\n'.join(server.status() for server in servers) or '没有配置 MCP 服务。')
        elif cmd == '/tools':
            show(agent.loop.execute.describe(arg.strip()))
        elif cmd == '/files':
            show(ws.find_files(arg))
        elif cmd == '/read':
            show(ws.read_file(arg))
        elif cmd in getattr(agent, 'local_commands', {}):
            show(agent.local_commands[cmd](manager, key, self.online, arg.strip()))
        else:
            show('未知命令')

    async def execute(self, line):
        key = self.manager.key(CLI)
        cmd, _, arg = line.partition(' ')
        if not cmd.startswith('/'):
            self.emit(self.manager.user_text(key, line, online=self.online))
        elif cmd in SHARE_COMMANDS:
            self.emit(self.sharing.command(key, cmd, arg))
        elif cmd == '/attach':
            if not self.online:
                raise ValueError('附件问答需要 --online，文字摘录将发送给当前模型')
            from attachments import attach
            self.emit(await attach(self.manager, key, arg))
        elif cmd in ('/schedules', '/inbox', '/remind'):
            if self.reminders is None:
                from reminders import ReminderCommands
                self.reminders = ReminderCommands(self.manager.sessions)
            self.emit(await self.reminders.execute(cmd, arg.strip()))
        elif cmd in TASK_COMMANDS:
            self._task(key, cmd, arg)
        elif cmd == '/synthesize' or cmd in MEMORY_COMMANDS:
            await self._memory(key, cmd, arg)
        elif cmd in ('/skill', '/skills'):
            self._skill(key, cmd, arg)
        elif cmd in SESSION_COMMANDS:
            await self._session(key, cmd, arg)
        else:
            self._tools(key, cmd, arg)
