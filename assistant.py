"""A small workspace assistant. Python 3.10+, optional online transport."""

import governance
import argparse
import asyncio
import os
import json
from pathlib import Path
import sqlite3
import stat
import sys
from tempfile import TemporaryDirectory
from contextlib import closing
from dataclasses import replace
from extensions import Catalog

from agent import AgentRequest, CLI, SessionManager
from application import RuntimeConfig, ModelProfile, build_agent, make_agent as assemble
from budget import ContextBudget, Limits
from commands import LocalCommands, show_history as render_history
from provider import Timeouts
from runtime import CURRENT_RUN
from run_manager import RunManager
from workspace import TOOLS, Workspace
import mcp_client

# Keep existing imports working for callers embedding the assistant.
from context_builder import SYSTEM as SYSTEM
from file_tools import LIMIT as LIMIT
from loop import AgentLoop as AgentLoop
from provider import chat as chat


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
    name, args = [
        ('find_files', {}),
        ('read_file', {'path': 'plan.md'}),
        ('read_file', {'path': 'update.md'}),
    ][i]
    call = dict(id=f'c{i}', type='function', function=dict(name=name, arguments=json.dumps(args)))
    return dict(finish_reason='tool_calls', message=dict(tool_calls=[call]))


def show(text):
    print(''.join(c if c.isprintable() or c in '\n\t' else '?' for c in text), flush=True)


def show_history(sessions, detail):
    render_history(sessions, detail, show)


def make_agent(
    sessions, workspace, model=chat, limits=Limits(), trace=show, context=ContextBudget(), **kwargs
):
    return assemble(sessions, workspace, model, limits, trace, context, **kwargs)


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
    show(
        f'  {response.stop_reason} · 迭代 {usage.iterations} 轮 · 模型 {usage.model_calls} 次'
        f' · 工具 {usage.tool_calls} 次{tokens} · {usage.duration_ms} ms'
    )


def main():
    if sys.argv[1:2] == ['--governance']:
        return governance.admin(Path(__file__).resolve().with_name('.sessions.sqlite3'), sys.argv[2:])
    if sys.argv[1:2] == ['--eval']:
        from baseline import main as evaluate
        raise SystemExit(asyncio.run(evaluate(sys.argv[2:])))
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
    reader = asyncio.StreamReader(limit=4 * 1024 * 1024)
    transport, _ = await asyncio.get_running_loop().connect_read_pipe(
        lambda: asyncio.StreamReaderProtocol(reader), sys.stdin
    )
    try:
        while True:
            if terminal:
                print('你 › ', end='', flush=True)
            line = await reader.readline()
            if not line:
                break
            yield line.decode(encoding).strip()
            await asyncio.sleep(0)
    finally:
        transport.close()


def parse_options():
    parser = argparse.ArgumentParser(prog='penguin', description='🐧 Penguin · 本地个人助手',
                                     epilog='本机治理 penguin --governance --help，离线评测 penguin --eval --help')
    parser.add_argument('--version', action='version', version='🐧 Penguin 0.1.0')
    parser.add_argument('--workspace', default='.')
    parser.add_argument('--session', help='切换到指定会话，不存在时创建')
    parser.add_argument('--demo', action='store_true')
    parser.add_argument(
        '--max-iterations', type=int, default=Limits.iterations, help='普通迭代上限，默认 100'
    )
    parser.add_argument('--max-total-tokens', type=int, help='每次提问累计 Token 上限')
    parser.add_argument('--run-timeout', type=float, help='每次提问的时间预算（秒）')
    parser.add_argument('--context-window', type=int, help='单次模型请求的上下文窗口（Token）')
    parser.add_argument('--max-tools', type=int, default=Limits.tools, help='每次提问最多执行的工具次数')
    parser.add_argument('--connect-timeout', type=float, default=Timeouts.connect, help='连接超时秒数')
    parser.add_argument(
        '--first-token-timeout', type=float, default=Timeouts.first, help='首次有效响应超时秒数'
    )
    parser.add_argument('--progress-timeout', type=float, default=Timeouts.progress, help='生成停滞超时秒数')
    parser.add_argument('--request-timeout', type=float, help='单次模型请求的总秒数')
    parser.add_argument('--summary-model', help='同一端点的摘要模型名，默认复用主模型')
    parser.add_argument('--online', action='store_true', help='允许向所配模型发送问题、历史和工具结果')
    parser.add_argument('--auto-resume', action='store_true', help='允许启动时恢复符合条件的只读任务')
    parser.add_argument(
        '--tool-plugin', action='append', default=[], help='加载可信 Python 工具文件的绝对路径，可重复'
    )
    parser.add_argument('--disable-tool', action='append', default=[], help='禁用指定模型工具，可重复')
    parser.add_argument(
        '--allow-effect', action='append', default=[], help='授权指定有副作用的前台工具，可重复'
    )
    parser.add_argument(
        '--require-approval', action='append', default=[], help='指定工具执行前逐次审批，可重复'
    )
    parser.add_argument(
        '--web', action='store_true', help='开放公网网页读取，配置 Brave 密钥后同时开放搜索，逐次审批'
    )
    parser.add_argument('--mcp', help='可信本地 MCP 服务 JSON 配置的绝对路径')
    parser.add_argument('--no-skills', action='store_true', help='关闭技能目录、手动使用和模型自动选择')
    parser.add_argument(
        '--llm-memory', action='store_true', help='在线时额外调用模型，从本轮用户原话提取待确认记忆'
    )
    parser.add_argument('--no-learning', action='store_true', help='暂停自动学习，保留记忆召回和手动管理')
    parser.add_argument('--embedding-model', help='启用本机向量检索，指定嵌入模型名')
    parser.add_argument('--embedding-port', type=int, default=11434, help='127.0.0.1 上的向量服务端口')
    parser.add_argument('--embedding-threshold', type=float, default=0.65, help='向量召回的余弦相似度下限')
    parser.add_argument('--no-memory', action='store_true', help='本次关闭长期记忆读写，保留会话历史')
    parser.add_argument('--attachments', action='store_true', help='允许微信或 QQ 私聊读取附件并发送文字摘录给模型')
    parser.add_argument('--workflow', action='store_true', help='允许前台计划与主动澄清')
    parser.add_argument('--multi-agent', action='store_true', help='允许终端前台委派只读研究任务')
    parser.add_argument('--plugin-manifest', action='append', default=[], help='可信插件 JSON 清单的绝对路径')
    parser.add_argument('--enable-plugin', action='append', default=[], help='明确启用指定清单 ID')
    parser.add_argument('--disable-plugin', action='append', default=[], help='加载前排除指定插件 ID 或路径')
    parser.add_argument('--list-plugins', action='store_true', help='静态检查清单并退出，不执行入口')
    parser.add_argument('--reminders', action='store_true', help='允许终端模型查看本机提醒、提出变更审批')
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument('--scheduler', action='store_true', help='独立运行本工作区的本机提醒调度器')
    for channel in ('wechat', 'qq'):
        modes.add_argument('--' + channel, action='store_true', help='运行已绑定的个人私聊')
        modes.add_argument('--' + channel + '-pair', action='store_true', help='扫码绑定个人私聊')
    parser.add_argument('--chat-read', action='store_true', help='允许微信或 QQ 只读访问工作区')
    modes.add_argument('--feishu', action='store_true', help='使用飞书个人私聊长连接，需要 --online')
    modes.add_argument('--feishu-pair', action='store_true', help='仅获取本人的飞书私聊身份')
    parser.add_argument('--feishu-read', action='store_true', help='允许已配对的私聊只读访问工作区')
    options = parser.parse_args()
    if options.list_plugins:
        return parser, options, None
    if (options.plugin_manifest or options.enable_plugin) and (
        options.scheduler or options.demo or options.wechat_pair or options.qq_pair
        or options.feishu_pair or options.feishu or ((options.wechat or options.qq) and not options.attachments)
    ):
        parser.error('清单仅适用于终端或启用 --attachments 的微信和 QQ 私聊')
    if options.attachments and not (options.wechat or options.qq):
        parser.error('--attachments 用于微信或 QQ 私聊，终端可直接使用 /attach')
    if options.scheduler and (options.demo or options.online or options.mcp or options.tool_plugin):
        parser.error('--scheduler 请单独运行，无需模型或外部工具')
    if options.reminders and (not options.online or options.demo):
        parser.error('--reminders 需要终端 --online 模式')
    if options.multi_agent and (not options.online or options.demo):
        parser.error('--multi-agent 需要终端 --online 模式')
    if options.chat_read and not (options.wechat or options.qq):
        parser.error('--chat-read 需要 --wechat 或 --qq')
    if (options.wechat or options.qq) and not options.online:
        parser.error('微信和 QQ 私聊需要 --online')
    if options.feishu_read and not options.feishu:
        parser.error('--feishu-read 需要 --feishu')
    if options.feishu and not options.online:
        parser.error('--feishu 需要 --online')
    personal_chat = options.wechat or options.wechat_pair or options.qq or options.qq_pair
    if options.feishu or options.feishu_pair or personal_chat:
        if (
            options.demo
            or options.session is not None
            or options.reminders
            or options.multi_agent
            or options.mcp
            or options.tool_plugin
            or options.allow_effect
            or options.web
            or options.auto_resume
            or options.llm_memory
            or options.embedding_model
        ):
            parser.error('渠道模式使用独立私聊，不支持演示、指定会话、外部工具、自动恢复或个人记忆')

    allowed = list(options.allow_effect)
    if options.web:
        if not options.online:
            parser.error('--web 需要 --online')
        allowed.append('web_fetch')
        if os.getenv('BRAVE_SEARCH_API_KEY'):
            allowed.append('web_search')
        else:
            print('已开启网页读取。未配置 BRAVE_SEARCH_API_KEY，搜索未开启。')
    if options.demo and (
        options.mcp or options.tool_plugin or options.disable_tool or allowed or options.require_approval
    ):
        parser.error('离线演示使用固定工具集')
    try:
        limits = Limits(
            iterations=options.max_iterations,
            tools=options.max_tools,
            seconds=options.run_timeout,
            tokens=options.max_total_tokens,
        )
        context = ContextBudget(options.context_window)
        settings = Timeouts(
            options.connect_timeout,
            options.first_token_timeout,
            options.progress_timeout,
            options.request_timeout,
        )
    except ValueError as exc:
        parser.error(str(exc))
    config = RuntimeConfig(
        limits,
        context,
        settings,
        ModelProfile.configured(),
        options.summary_model,
        plugins=tuple(options.tool_plugin),
        disabled_plugins=tuple(options.disable_plugin),
        reminders=options.reminders,
        workflow=options.workflow,
        multi_agent=options.multi_agent,
        disabled=tuple(options.disable_tool),
        allowed=tuple(allowed),
        reviewed=tuple(options.require_approval),
        skills=not options.no_skills,
        memory=not options.no_memory,
        learning=not options.no_learning,
        llm_memory=options.online and options.llm_memory,
        embedding_model=options.embedding_model,
        embedding_port=options.embedding_port,
        embedding_threshold=options.embedding_threshold,
    )
    return parser, options, config


def channel_runner(options):
    if options.wechat or options.wechat_pair or options.qq or options.qq_pair:
        import messengers
        return messengers.run
    if options.feishu or options.feishu_pair:
        import feishu
        return feishu.run


async def cli():
    parser, options, config = parse_options()
    try:
        catalog = Catalog(options.plugin_manifest, options.enable_plugin, options.disable_plugin, options.tool_plugin)
        if options.list_plugins:
            print(catalog.describe())
            for entry in options.tool_plugin:
                print(f'{entry} · 旧式工具入口')
            return
        with catalog.start(parsers_only=options.wechat or options.qq) as bundle:
            for warning in bundle.warnings:
                print(warning, file=sys.stderr)
            await run_configured(parser, options, replace(config, extensions=bundle))
    except (ValueError, OSError) as exc:
        parser.error(str(exc))


async def run_configured(parser, options, config):
    try:
        runner = channel_runner(options)
    except ImportError as exc:
        parser.error(f'缺少 {exc.name}，请按 README 安装私聊依赖')
    if runner:
        try:
            return await runner(options, config)
        except ImportError as exc:
            parser.error(f'缺少 {exc.name}，请按 README 安装私聊依赖')
        except (ValueError, OSError, sqlite3.Error) as exc:
            parser.error(str(exc))
    if options.scheduler:
        from reminders import Reminders, serve
        try:
            sessions = SessionManager(Path(__file__).resolve().with_name('.sessions.sqlite3'), Workspace(options.workspace))
            with closing(sessions.db):
                await serve(Reminders(sessions.db, sessions.root))
        except (ValueError, OSError, sqlite3.Error) as exc:
            parser.error(str(exc))
        return
    if options.demo:
        print('🐧 Penguin · 离线模拟模型 · 读取真实样例文件')
        with TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'plan.md').write_text(
                '# 读书会\n旧安排为周六下午三点。最终安排以 update.md 为准。', encoding='utf-8'
            )
            (root / 'update.md').write_text(
                '# 读书会变更\n时间改为周日上午十点，地点为二楼阅览室。', encoding='utf-8'
            )
            ws = Workspace(root)
            sessions = SessionManager(':memory:', ws)
            try:
                agent = make_agent(
                    sessions,
                    ws,
                    demo,
                    config.limits,
                    context=config.context,
                    config_dir=root / '.penguin',
                    skills_enabled=False,
                )
                await ask(agent, '读书会什么时候开始？')
            finally:
                sessions.db.close()
        return
    try:
        async with mcp_client.connect(options.mcp) as servers:
            await interactive(options, config, servers)
    except ValueError as exc:
        parser.error(str(exc))


def welcome(agent, ws, servers, online):
    sessions = agent.sessions
    encoder = agent.memory.encoder if agent.memory else None
    show(f'🐧 Penguin · 工作区 {ws.root} · 会话 {sessions.resolve(CLI)}')
    print(
        '/files [关键词]   /read 路径   /context   /summary   /constraints   /history [--full]   /new [名称]   /list   /switch 名称   /reset   /quit'
    )
    print(
        '已启用模型。个人配置、运行环境、问题、会话历史、摘要、召回的记忆和工具结果可发送到配置端点。'
        if online
        else '本地模式。启用自然语言问答请配置模型并添加 --online。'
    )
    if online:
        print('/attach 文件1 文件2 -- 问题（摘录将发给模型）')
    print('/links   /link   /unlink   /share   /shares   /unshare   /proposals   /adopt   /discard')
    print('/remind   /schedules   /inbox [跳过条数]')
    print('/deliveries   /retry 回复ID（仅补发）   /retry-run 执行ID（重试失败的执行）')
    print('/trace 任务ID [--timing 或 --export]   /usage today   /capabilities [工具名]')
    if getattr(agent, 'local_commands', None):
        print('本地插件命令 · ' + '   '.join(sorted(agent.local_commands)))
    if agent.loop.workflow:
        print('/plan [任务ID]   /answer 问题编号 回答   /change 问题编号 缩小范围')
    print('/status   /pause   /continue [ID]   /stop [ID|all]   /steer 内容   /queue [内容|clear|resume]')
    if servers:
        show('/mcp 查看服务状态。MCP 工具需要逐次审批。')
        for server in servers:
            show(server.status())
    if agent.memory:
        print('/consolidate [关键词]   /synthesize ID ID   /merge ID ID =最终内容   /sources ID')
        print('/remember [类别] 主题=内容   /memory [关键词]   /update ID 内容   /forget ID   /recall 问题')
        print(
            ('偏好学习已开启' if agent.memory.learning else '偏好学习已暂停')
            + ' · /candidates   /accept ID   /dismiss ID   /relearn 主题'
        )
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


async def interactive(options, config, servers):
    ws = Workspace(options.workspace)
    path = Path(__file__).resolve().with_name('.sessions.sqlite3')

    def trace(text):
        run = CURRENT_RUN.get()
        if not run or run.context_key == run.key:
            show(text)

    sessions = SessionManager(path, ws)
    with closing(sessions.db):
        agent = build_agent(sessions, ws, config, servers, trace)
        manager = RunManager(agent, lambda key, text: show(text), on_result=show_usage)
        commands = LocalCommands(manager, ws, servers, options.online, show)
        try:
            if options.session is not None:
                name = options.session.strip()
                if name in sessions.list_sessions(CLI):
                    sessions.switch(CLI, name)
                else:
                    sessions.create(CLI, name)
            welcome(agent, ws, servers, options.online)
            commands.startup(options.auto_resume)
            async for line in console_lines():
                if not line:
                    continue
                if line.partition(' ')[0] == '/quit':
                    break
                try:
                    await commands.execute(line)
                except (
                    ValueError,
                    OSError,
                    KeyError,
                    IndexError,
                    TypeError,
                    AttributeError,
                    sqlite3.Error,
                ) as exc:
                    show(f'本轮没有保存 · {exc}')
        except (EOFError, KeyboardInterrupt):
            print()
        finally:
            await commands.close()
            await manager.close()


if __name__ == '__main__':
    main()
