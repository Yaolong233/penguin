"""A small workspace assistant. Python 3.10+, optional online transport."""
import argparse
import asyncio
from functools import partial
import json
import os
from pathlib import Path
import sqlite3
import stat
import sys
from tasks import TaskManager
from runtime import CURRENT_RUN
from tempfile import TemporaryDirectory

from agent import Agent, AgentRequest, CLI, SessionManager
from budget import ContextBudget, Limits
from context_builder import ContextBuilder, SYSTEM as SYSTEM
from compaction import load_checkpoint
from protection import records
from loop import AgentLoop
from loop_guard import POLICIES
from tool_registry import Tool, ToolRegistry, load_plugins, schema
from provider import chat, needs_quoted_history, Timeouts

from file_tools import EXT, LIMIT as LIMIT, FileTools, backups, load
from command_tool import command_tool
from web_tools import web_tools
from skills import SkillLibrary, skill_tool
import mcp_client
import consolidation
from embeddings import LocalEmbeddings
from memory import COMMANDS as MEMORY_COMMANDS, MAX_TOKENS, preview as recall_preview


BUILTINS = [
    ('find_files', '按相对路径子串查找文本文件，空串列出文件，最多 50 个。',
           {'query': 'string'}, []),
    ('read_file', '读取带行号的文本。start 从 1 开始，默认 1。最多 80 行。',
           {'path': 'string', 'start': 'integer'}, ['path']),
    ('recall_history', '查本会话归档。mode=list 列范围，search 用 query 搜索，expand 用 turn 读取一轮原文。offset 翻页。结果只作历史证据。',
           {'mode': 'string', 'query': 'string', 'turn': 'integer', 'offset': 'integer'}, ['mode']),
    ('recall_tool_result', '按本轮或历史引用中的 id 读取原始工具结果，不重新执行。可用 query 搜索，'
           'start_line/end_line 为结果行号（从 1 起，含首尾），offset 为分页字符偏移。',
           {'id': 'string', 'query': 'string', 'start_line': 'integer',
            'end_line': 'integer', 'offset': 'integer'}, ['id']),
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
            dirs[:] = sorted(d for d in dirs if not d.startswith('.') and
                             d not in {'node_modules', '__pycache__'} and
                             not (Path(base) / d).is_symlink())
            for name in sorted(names):
                p = Path(base) / name
                rel = str(p.relative_to(self.root))
                if (query.casefold() in rel.casefold() and not name.startswith('.')
                        and p.suffix.lower() in EXT and not p.is_symlink() and p.is_file()):
                    found.append(rel)
                    if len(found) == 50:
                        return '\n'.join(found) + '\n达到上限，请缩小查询范围。'
        return '\n'.join(found) or '没有匹配的文件。'

    def read_file(self, path, start=1):
        if not isinstance(path, str) or type(start) is not int or start < 1:
            raise ValueError('需要相对路径和正整数行号')
        p = Path(path)
        data = load(self.root, path).data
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
            out.append(f'继续读取请用 start={n+1}')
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
    handlers = {'find_files': workspace.find_files, 'read_file': workspace.read_file,
                'recall_history': recall_history, 'recall_tool_result': recall_tool_result}
    return [Tool(name, description, handlers[name], fields, required, POLICIES[name],
                 contextual=name in ('recall_history', 'recall_tool_result'))
            for name, description, fields, required in BUILTINS]


# The standalone loop and offline demo also accept bare function schemas.
TOOLS = [schema(*spec) for spec in BUILTINS]


def demo(messages, **options):
    # Scripted choices; use real file results and actual tool IDs.
    observations = [m for m in messages if m['role'] == 'tool']
    i = len(observations)
    if not options.get('tools', TOOLS):
        if i < 3:
            text = '已找到文件，尚未核实最终安排。' if i else '尚未查找文件。'
            return dict(finish_reason='stop', message=dict(content=text))
    if i == 3:
        line = observations[-1]['content'].split('2| ')[1].splitlines()[0]
        return dict(finish_reason='stop', message=dict(content=line + ' [update.md:2]'))
    name, args = [('find_files', {}), ('read_file', {'path': 'plan.md'}),
                  ('read_file', {'path': 'update.md'})][i]
    call = dict(id=f'c{i}', type='function', function=dict(name=name, arguments=json.dumps(args)))
    return dict(finish_reason='tool_calls', message=dict(tool_calls=[call]))


def show(text):
    print(''.join(c if c.isprintable() or c in '\n\t' else '?' for c in text),flush=True)


def show_history(sessions, detail):
    if detail not in ('', '--full'):
        raise ValueError('用法 /history [--full]')
    full = detail == '--full'
    for msg in sessions.history(CLI, full=full, limit=-1 if full else 6):
        if msg['role'] == 'tool':
            show(f"tool [{msg['tool_call_id']}] › {msg['content']}")
        elif msg.get('tool_calls'):
            if msg.get('content'):
                show('assistant › ' + msg['content'])
            for call in msg['tool_calls']:
                fn = call['function']
                show(f"assistant [{call['id']}] › {fn['name']} {fn['arguments']}")
        else:
            show(msg['role'] + ' › ' + msg['content'])


def make_agent(sessions, workspace, model=chat, limits=Limits(), trace=show, context=ContextBudget(),
               *, config_dir=None, providers=(), previews=None, summary_model=None, policies=None,
               extra_tools=(), disabled=(), allow_effects=(), require_approval=(), skills_enabled=True,
               memory_enabled=True, learning=True, llm_memory=False, encoder=None):
    if sessions.root != str(workspace.root):
        raise ValueError("会话与工具的工作区不一致")
    online = model is chat or (isinstance(model, partial) and model.func is chat)
    if online and context.window is None and os.getenv('ASSISTANT_MODEL') == 'deepseek-flash':
        context = ContextBudget(1_000_000)
    disabled, require_approval = set(disabled), set(require_approval)
    if not skills_enabled:
        disabled.add('load_skill')
    skills = None if 'load_skill' in disabled else SkillLibrary(config_dir)
    builder = ContextBuilder(workspace.root, config_dir=config_dir, providers=providers, skills=skills,
                             quote_history=online and needs_quoted_history())
    for restricted in (disabled, require_approval):
        if 'read_file' in restricted:
            restricted.add('search_text')
    registry = ToolRegistry([*builtin_tools(workspace), *FileTools(workspace, sessions).tools(),
                             command_tool(workspace.root), *web_tools(), skill_tool(), *extra_tools], disabled=disabled,
                            allow_effects=allow_effects, require_approval=require_approval, policies=policies)
    loop = AgentLoop(model, registry, registry.schemas(), limits, trace, context, summary_model,
                     {**registry.policies, **(policies or {})})
    return Agent(sessions, loop, builder, previews, memory_enabled=memory_enabled,
                 learning=learning, llm_memory=llm_memory, encoder=encoder)


async def ask(agent, question):
    response = await agent.process(AgentRequest(question, CLI))
    show(response.content)
    if response.stop_reason == 'cancelled':
        raise KeyboardInterrupt
    show_usage(response)


def show_usage(response):
    usage = response.usage
    label = '估算' if usage.estimated else '合计'
    if usage.incomplete:
        label += '（不完整）'
    tokens = f' · Token {label} {usage.total_tokens}'
    if None not in (usage.input_tokens, usage.output_tokens):
        tokens += f' · 输入 {usage.input_tokens} / 输出 {usage.output_tokens}'
    if usage.cached_tokens is not None and usage.model_calls:
        tokens += f' · 缓存命中 {usage.cached_tokens}'
    if usage.reasoning_tokens is not None and usage.model_calls:
        tokens += f' · 推理 {usage.reasoning_tokens}'
    show(f'  {response.stop_reason} · 迭代 {usage.iterations} 轮 · 模型 {usage.model_calls} 次'
         f' · 工具 {usage.tool_calls} 次{tokens} · {usage.duration_ms} ms')


def main():
    try:
        asyncio.run(cli())
    except KeyboardInterrupt:
        print()


async def console_lines():
    # Let the event loop keep streaming and accepting /stop while stdin is idle.
    if stat.S_ISREG(os.fstat(sys.stdin.fileno()).st_mode):
        for line in sys.stdin:
            yield line.strip()
            await asyncio.sleep(0)
        return
    # The transport can close stdin at EOF while complete commands are still buffered.
    terminal, encoding = sys.stdin.isatty(), sys.stdin.encoding or 'utf-8'
    reader = asyncio.StreamReader(limit=4*1024*1024)
    transport,_ = await asyncio.get_running_loop().connect_read_pipe(
        lambda: asyncio.StreamReaderProtocol(reader),sys.stdin)
    try:
        while True:
            if terminal:
                print('你 › ',end='',flush=True)
            line = await reader.readline()
            if not line:
                break
            yield line.decode(encoding).strip()
            await asyncio.sleep(0)
    finally:
        transport.close()


async def cli():
    parser = argparse.ArgumentParser(prog='penguin', description='🐧 Penguin · 本地个人助手')
    parser.add_argument('--version', action='version', version='🐧 Penguin 0.1.0')
    parser.add_argument('--workspace', default='.')
    parser.add_argument('--session', help='切换到指定会话，不存在时创建')
    parser.add_argument('--demo', action='store_true')
    parser.add_argument('--max-iterations', type=int, default=Limits.iterations, help='普通迭代上限，默认 100')
    parser.add_argument('--max-total-tokens', type=int, help='每次提问累计 Token 上限')
    parser.add_argument('--run-timeout', type=float, help='每次提问的时间预算（秒）')
    parser.add_argument('--context-window', type=int, help='单次模型请求的上下文窗口（Token）')
    parser.add_argument('--max-tools', type=int, default=Limits.tools, help='每次提问最多执行的工具次数')
    parser.add_argument('--connect-timeout', type=float, default=Timeouts.connect, help='连接超时秒数')
    parser.add_argument('--first-token-timeout', type=float, default=Timeouts.first, help='首次有效响应超时秒数')
    parser.add_argument('--progress-timeout', type=float, default=Timeouts.progress, help='生成停滞超时秒数')
    parser.add_argument('--request-timeout', type=float, help='单次模型请求的总秒数')
    parser.add_argument('--summary-model', help='同一端点的摘要模型名，默认复用主模型')
    parser.add_argument('--online', action='store_true', help='允许向所配模型发送问题、历史和工具结果')
    parser.add_argument('--auto-resume', action='store_true', help='允许启动时恢复符合条件的只读任务')
    parser.add_argument('--tool-plugin', action='append', default=[], help='加载可信 Python 工具文件的绝对路径，可重复')
    parser.add_argument('--disable-tool', action='append', default=[], help='禁用指定模型工具，可重复')
    parser.add_argument('--allow-effect', action='append', default=[], help='授权指定有副作用的前台工具，可重复')
    parser.add_argument('--require-approval', action='append', default=[], help='指定工具执行前逐次审批，可重复')
    parser.add_argument('--web', action='store_true', help='开放公网网页读取，配置 Brave 密钥后同时开放搜索，逐次审批')
    parser.add_argument('--mcp', help='可信本地 MCP 服务 JSON 配置的绝对路径')
    parser.add_argument('--no-skills', action='store_true', help='关闭技能目录、手动使用和模型自动选择')
    parser.add_argument('--llm-memory', action='store_true', help='在线时额外调用模型，从本轮用户原话提取待确认记忆')
    parser.add_argument('--no-learning', action='store_true', help='暂停自动学习，保留记忆召回和手动管理')
    parser.add_argument('--embedding-model', help='启用本机向量检索，指定嵌入模型名')
    parser.add_argument('--embedding-port', type=int, default=11434, help='127.0.0.1 上的向量服务端口')
    parser.add_argument('--embedding-threshold', type=float, default=0.65, help='向量召回的余弦相似度下限')
    parser.add_argument('--no-memory', action='store_true', help='本次关闭长期记忆读写，保留会话历史')
    options = parser.parse_args()
    if options.web:
        if not options.online:
            parser.error('--web 需要 --online')
        options.allow_effect.append('web_fetch')
        if os.getenv('BRAVE_SEARCH_API_KEY'):
            options.allow_effect.append('web_search')
        else:
            print('已开启网页读取。未配置 BRAVE_SEARCH_API_KEY，搜索未开启。')
    if options.demo and (options.mcp or options.tool_plugin or options.disable_tool or options.allow_effect or options.require_approval):
        parser.error('离线演示使用固定工具集')
    try:
        limits = Limits(iterations=options.max_iterations, tools=options.max_tools,
                        seconds=options.run_timeout, tokens=options.max_total_tokens)
        context = ContextBudget(options.context_window)
        settings = Timeouts(options.connect_timeout, options.first_token_timeout,
                            options.progress_timeout, options.request_timeout)
    except ValueError as exc:
        parser.error(str(exc))
    if options.demo:
        print('🐧 Penguin · 离线模拟模型 · 读取真实样例文件')
        with TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'plan.md').write_text('# 读书会\n旧安排为周六下午三点。最终安排以 update.md 为准。', encoding='utf-8')
            (root / 'update.md').write_text('# 读书会变更\n时间改为周日上午十点，地点为二楼阅览室。', encoding='utf-8')
            ws = Workspace(root)
            sessions = SessionManager(':memory:', ws)
            try:
                agent = make_agent(sessions, ws, demo, limits, context=context, config_dir=root / '.penguin',skills_enabled=False)
                await ask(agent, '读书会什么时候开始？')
            finally:
                sessions.db.close()
        return
    try:
        async with mcp_client.connect(options.mcp) as servers:
            await interactive(parser, options, limits, context, settings, servers)
    except ValueError as exc:
        parser.error(str(exc))


async def interactive(parser, options, limits, context, settings, servers):
    external = [tool for server in servers for tool in server.tools]
    options.allow_effect.extend(tool.name for server in servers for tool in server.tools
                                if tool.original in server.allow)
    ws = Workspace(options.workspace)
    path = Path(__file__).resolve().with_name('.sessions.sqlite3')
    sessions = SessionManager(path, ws)
    model = partial(chat, settings=settings)
    summary_model = partial(model, model=options.summary_model) if options.summary_model else None
    def trace(text):
        run = CURRENT_RUN.get()
        if not run or run.context_key == run.key:
            show(text)

    try:
        encoder = None
        if options.embedding_model and not options.no_memory:
            encoder = LocalEmbeddings(options.embedding_model, options.embedding_port, options.embedding_threshold)
        agent = make_agent(sessions, ws, model, limits=limits, context=context, summary_model=summary_model,
                           encoder=encoder,
                           trace=trace, extra_tools=[*load_plugins(options.tool_plugin), *external],
                           disabled=options.disable_tool, allow_effects=options.allow_effect,
                           require_approval=options.require_approval, skills_enabled=not options.no_skills,
                           memory_enabled=not options.no_memory, learning=not options.no_learning,
                           llm_memory=options.online and options.llm_memory)
    except ValueError as exc:
        sessions.db.close()
        parser.error(str(exc))
    manager = TaskManager(agent,lambda key,text: show(text),on_result=show_usage)
    review = None

    async def review_memories(ids):
        try:
            show(await consolidation.synthesize(agent.memory, agent.loop, ids))
        except (ValueError, sqlite3.Error) as exc:
            show(f'整合建议未完成 · {exc}')

    try:
        if options.session is not None:
            name = options.session.strip()
            if name in sessions.list_sessions(CLI):
                sessions.switch(CLI, name)
            else:
                sessions.create(CLI, name)
        show(f'🐧 Penguin · 工作区 {ws.root} · 会话 {sessions.resolve(CLI)}')
        print('/files [关键词]   /read 路径   /context   /summary   /constraints   /history [--full]   /new [名称]   /list   /switch 名称   /reset   /quit')
        print('已启用模型。个人配置、运行环境、问题、会话历史、摘要、召回的记忆和工具结果可发送到配置端点。' if options.online
              else '本地模式。启用自然语言问答请配置模型并添加 --online。')
        print('/status   /pause   /continue [ID]   /stop [ID|all]   /steer 内容   /queue [内容|clear|resume]')
        if servers:
            show('/mcp 查看服务状态。MCP 工具需要逐次审批。')
            for server in servers:
                show(server.status())
        if agent.memory:
            print('/consolidate [关键词]   /synthesize ID ID   /merge ID ID =最终内容   /sources ID')
            print('/remember [类别] 主题=内容   /memory [关键词]   /update ID 内容   /forget ID   /recall 问题')
            print(('偏好学习已开启' if agent.memory.learning else '偏好学习已暂停') +
                  ' · /candidates   /accept ID   /dismiss ID   /relearn 主题')
        if encoder:
            show(f'本机向量检索 · {encoder.url} · 会发送问题与未索引的有效记忆')
        if agent.extractor:
            print('已启用模型记忆提取 · 每轮最多额外请求一次 · /accept ID 确认后保存')
        if agent.builder.skills:
            print('/skills   /skill 名称 [任务]')
            for warning in agent.builder.skills.warnings:
                show(warning)
        print('/backups   /tools [工具名]   /bg 任务内容   /jobs   /result ID')
        print('/approvals   /approve 编号   /deny 编号   /audit [任务ID]')
        def startup(automatic=False):
            message = manager.startup(manager.key(CLI),automatic)
            if message:
                show(message)
        startup(options.online and options.auto_resume)
        async for line in console_lines():
            key = manager.key(CLI)
            cmd, _, arg = line.partition(' ')
            if not line:
                continue
            try:
                if cmd == '/quit':
                    break
                elif cmd in ('/status','/pause','/continue','/stop','/steer','/queue','/bg','/jobs','/result'):
                    if (not options.online and (cmd in ('/continue','/steer','/bg') or
                            (cmd=='/queue' and arg not in ('','clear')))):
                        show('执行任务需要 --online。')
                    else:
                        show(manager.control(key,cmd,arg))
                elif cmd in ('/approvals', '/approve', '/deny', '/audit'):
                    show(manager.control(key, cmd, arg))
                elif cmd == '/synthesize':
                    if not options.online or not agent.memory:
                        show('模型分析需要 --online 并启用长期记忆。')
                    elif review and not review.done():
                        show('上一条整合建议仍在生成。')
                    else:
                        review = asyncio.create_task(review_memories(arg))
                elif cmd == '/recall' and encoder:
                    hits = await agent.memory.search(arg.strip(), MAX_TOKENS, show)
                    show(recall_preview(hits))
                elif cmd in MEMORY_COMMANDS:
                    show(manager.control(key, cmd, arg))
                elif cmd in ('/skill', '/skills'):
                    library = agent.builder.skills
                    if not library:
                        show('技能已关闭。')
                    elif cmd == '/skills':
                        show(library.describe())
                    else:
                        show(library.command(manager,key,arg,options.online))
                elif cmd == '/backups':
                    show(backups(manager,key))
                elif cmd == '/mcp':
                    show('\n'.join(server.status() for server in servers) or '没有配置 MCP 服务。')
                elif cmd == '/tools':
                    show(agent.loop.execute.describe(arg.strip()))
                elif cmd == '/files':
                    show(ws.find_files(arg))
                elif cmd == '/read':
                    show(ws.read_file(arg))
                elif cmd == '/context':
                    preview = await agent.build_context(AgentRequest('', CLI), sessions.resolve(CLI))
                    show(preview.describe(agent.loop.tools))
                elif cmd == '/constraints':
                    items = records(sessions.db, sessions.scope(CLI), sessions.resolve(CLI), all_states=True)
                    lines = [f'{i.id} P{i.priority} {i.status} {i.quote}'
                             + (f' → {i.changed_by}' if i.changed_by else '')
                             + (f' · 关联轮次 {i.related}' if i.related else '') for i in items]
                    show('\n'.join(lines) or '本会话尚无归档约束。')
                elif cmd == '/summary':
                    _, state = load_checkpoint(sessions.db, sessions.scope(CLI), sessions.resolve(CLI))
                    show(json.dumps(state, ensure_ascii=False, indent=2) if state else '本会话尚无历史摘要。')
                elif cmd == '/history':
                    show_history(sessions, arg.strip())
                elif cmd == '/new':
                    show('新会话 ' + sessions.create(CLI, arg.strip() or None))
                elif cmd == '/list':
                    current = sessions.resolve(CLI)
                    for name in sessions.list_sessions(CLI):
                        show(('* ' if name == current else '  ') + name)
                elif cmd == '/switch':
                    show('当前会话 ' + sessions.switch(CLI, arg.strip()))
                    startup()
                elif cmd == '/reset':
                    manager.reset(key)
                    print('已重置当前上下文，本地记录仍保留。')
                elif cmd.startswith('/'):
                    print('未知命令')
                else:
                    show(manager.user_text(key, line, online=options.online))
            except (ValueError, OSError, KeyError, IndexError, TypeError, AttributeError, sqlite3.Error) as exc:
                show(f'本轮没有保存 · {exc}')
    except ValueError as exc:
        parser.error(str(exc))
    except (EOFError, KeyboardInterrupt):
        print()
    finally:
        if review and not review.done():
            review.cancel()
            await asyncio.gather(review, return_exceptions=True)
        await manager.close()
        sessions.db.close()


if __name__ == '__main__':
    main()
