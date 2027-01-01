"""Construct an assistant independently of terminal I/O."""

from dataclasses import dataclass
from functools import partial
import os

from agent import Agent, CLI
from extensions import Extensions
from extraction import Extractor
from memory import MemoryStore
from budget import DEFAULT_CONTEXT, DEFAULT_LIMITS, ContextBudget, Limits
from command_tool import command_tool
from context_builder import ContextBuilder
from embeddings import LocalEmbeddings
from file_tools import FileTools
from loop import AgentLoop
from provider import chat, needs_quoted_history, Timeouts
from skills import SkillLibrary, skill_tool
from tool_registry import ToolRegistry, load_plugins
from web_tools import web_tools
from workspace import builtin_tools


@dataclass(frozen=True)
class ModelProfile:
    window: int | None = None
    quote_history: bool = False

    @classmethod
    def configured(cls):
        window = 1_000_000 if os.getenv('ASSISTANT_MODEL') == 'deepseek-flash' else None
        return cls(window, needs_quoted_history())


@dataclass(frozen=True)
class RuntimeConfig:
    limits: Limits = DEFAULT_LIMITS
    context: ContextBudget = DEFAULT_CONTEXT
    timeouts: Timeouts = Timeouts()
    profile: ModelProfile = ModelProfile()
    summary_model: str | None = None
    plugins: tuple[str, ...] = ()
    disabled: tuple[str, ...] = ()
    allowed: tuple[str, ...] = ()
    reviewed: tuple[str, ...] = ()
    skills: bool = True
    memory: bool = True
    learning: bool = True
    llm_memory: bool = False
    embedding_model: str | None = None
    embedding_port: int = 11434
    embedding_threshold: float = 0.65
    disabled_plugins: tuple[str, ...] = ()
    workflow: bool = False
    multi_agent: bool = False
    reminders: bool = False
    extensions: Extensions | None = None


def build_agent(
    sessions,
    workspace,
    config,
    servers,
    trace,
    *,
    config_dir=None,
    model_factory=None,
    memory_factory=MemoryStore,
    observer=None,
):
    bundle = config.extensions
    if bundle and bundle.model_factory:
        if model_factory:
            raise ValueError('重复的模型实现')
        model_factory = bundle.model_factory
    model = model_factory(config) if model_factory else partial(chat, settings=config.timeouts)
    summary = partial(model, model=config.summary_model) if config.summary_model else None
    encoder = None
    if config.embedding_model and config.memory:
        encoder = LocalEmbeddings(config.embedding_model, config.embedding_port, config.embedding_threshold)
    tools = list(load_plugins(config.plugins, disabled=config.disabled_plugins))
    if bundle:
        tools.extend(bundle.tools)
    allowed = list(config.allowed)
    if config.reminders:
        from reminders import reminder_tools
        tools.extend(reminder_tools(sessions))
        allowed.append('manage_reminder')
    for server in servers:
        tools.extend(server.tools)
        allowed.extend(t.name for t in server.tools if t.original in server.allow)
    agent = make_agent(
        sessions,
        workspace,
        model,
        config.limits,
        trace,
        config.context,
        config_dir=config_dir,
        profile=config.profile,
        summary_model=summary,
        encoder=encoder,
        extra_tools=tools,
        disabled=config.disabled,
        allow_effects=allowed,
        require_approval=config.reviewed,
        skills_enabled=config.skills,
        memory_enabled=config.memory,
        learning=config.learning,
        llm_memory=config.llm_memory,
        memory_factory=memory_factory,
        observer=observer,
        workflow=config.workflow,
        multi_agent=config.multi_agent,
    )
    if bundle:
        bundle.bind(agent.loop.execute)
    agent.parsers = bundle.parsers if bundle else {}
    agent.local_commands = bundle.commands if bundle else {}
    return agent


def make_agent(
    sessions,
    workspace,
    model=chat,
    limits=DEFAULT_LIMITS,
    trace=print,
    context=DEFAULT_CONTEXT,
    *,
    config_dir=None,
    providers=(),
    previews=None,
    summary_model=None,
    policies=None,
    extra_tools=(),
    disabled=(),
    allow_effects=(),
    require_approval=(),
    skills_enabled=True,
    memory_enabled=True,
    learning=True,
    llm_memory=False,
    encoder=None,
    profile=None,
    memory_factory=MemoryStore,
    observer=None,
    workflow=False,
    multi_agent=False,
):
    if sessions.root != str(workspace.root):
        raise ValueError('会话与工具的工作区不一致')
    if profile is None:
        # Compatibility for callers passing the built-in transport directly.
        transport = model.func if isinstance(model, partial) else model
        profile = ModelProfile.configured() if transport is chat else ModelProfile()
    if context.window is None:
        context = ContextBudget(profile.window)
    disabled, require_approval = set(disabled), set(require_approval)
    if not skills_enabled:
        disabled.add('load_skill')
    skills = None if 'load_skill' in disabled else SkillLibrary(config_dir)
    builder = ContextBuilder(
        workspace.root,
        config_dir=config_dir,
        providers=providers,
        skills=skills,
        quote_history=profile.quote_history,
    )
    for restricted in (disabled, require_approval):
        if 'read_file' in restricted:
            restricted.add('search_text')
    if workflow:
        from workflow import workflow_tools

        extra_tools = [*extra_tools, *workflow_tools()]
    team_factory = None
    if multi_agent:
        from delegation import Team, delegation_tools

        extra_tools = [*extra_tools, *delegation_tools()]
        team_factory = partial(Team, workspace)
    registry = ToolRegistry(
        [
            *builtin_tools(workspace),
            *FileTools(workspace, sessions).tools(),
            command_tool(workspace.root),
            *web_tools(),
            skill_tool(),
            *extra_tools,
        ],
        disabled=disabled,
        allow_effects=allow_effects,
        require_approval=require_approval,
        policies=policies,
    )
    loop = AgentLoop(
        model,
        registry,
        registry.schemas(),
        limits,
        trace,
        context,
        summary_model,
        {**registry.policies, **(policies or {})},
    )
    loop.database = sessions.db
    loop.workflow = workflow
    memory = None
    if memory_enabled:
        memory = memory_factory(
            sessions.db, sessions.scope(CLI), learning=learning, encoder=encoder, initialize=False
        )
    extractor = Extractor(memory, loop) if llm_memory and memory and learning else None
    return Agent(
        sessions,
        loop,
        builder,
        previews,
        memory=memory,
        extractor=extractor,
        team_factory=team_factory,
        observer=observer,
    )
