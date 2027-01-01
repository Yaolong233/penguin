"""Local, declarative workflows. No imports or execution from skill directories."""

from contextlib import contextmanager
from dataclasses import dataclass
import json
import os
from pathlib import Path
import re
import stat

from agent import CLI
from budget import estimate_tokens
from loop_guard import ToolPolicy
from runtime import CURRENT_RUN
from tool_registry import Tool


NAME = re.compile(r'[a-z0-9]+(?:-[a-z0-9]+)*')
MAX_FILE = 32 * 1024
MAX_HEADER = 8192
MAX_INDEX = 2400
BUILTIN = 'project-reader'
DESCRIPTION = '带读项目源码、追踪一次请求，解释 Agent 的设计取舍和可复用机制。'
GUIDE = """先确定用户要理解的行为，选一个可验证的小例子。默认一次只讲一个机制。
从输入开始追踪真实执行路径，指出谁做决定、读写了什么状态、如何处理失败，给出关键文件和行号。
面对 Agent 项目时，按问题选取感知、记忆、推理、行动、反思、协作、治理、组合中的相关方面。
让用户先看到这个例子的结果，再解释设计取舍和适用边界，分清源码事实和推断。
最后给出一个不要求手写代码的验证方法，说明改变哪个条件、预期观察到什么。不要仅罗列目录。"""


@contextmanager
def directory(path, parent=None):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent)
    try:
        yield fd
    finally:
        os.close(fd)


def read_entry(root, name, full):
    with directory(name, root) as folder:
        fd = os.open('SKILL.md', os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=folder)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_size > MAX_FILE:
            raise ValueError('要求普通单链接文件，最大 32 KiB')
        with os.fdopen(fd, 'rb', closefd=False) as f:
            if f.readline(6).rstrip(b'\r\n') != b'---':
                raise ValueError('缺少 YAML 文件头')
            header = bytearray()
            while len(header) <= MAX_HEADER:
                line = f.readline(MAX_HEADER + 1)
                if line.rstrip(b'\r\n') == b'---':
                    break
                if not line:
                    raise ValueError('文件头未结束')
                header.extend(line)
            else:
                raise ValueError('文件头超过 8 KiB')
            data = f.read(MAX_FILE + 1) if full else b''
            if len(data) > MAX_FILE:
                raise ValueError('技能正文过长')
    finally:
        os.close(fd)
    try:
        import yaml
    except ImportError as exc:
        raise ValueError('本地技能需要安装 PyYAML') from exc
    try:
        meta = yaml.load(bytes(header), Loader=yaml.BaseLoader)
    except (yaml.YAMLError, RecursionError) as exc:
        raise ValueError('无法解析 YAML 文件头') from exc
    if not isinstance(meta, dict) or meta.get('name') != name:
        raise ValueError('name 必须与目录名一致')
    desc = meta.get('description')
    if not isinstance(desc, str) or not 1 <= len(desc.strip()) <= 1024:
        raise ValueError('description 应为 1 到 1024 个字符')
    body = data.decode('utf-8').strip()
    if full and not body:
        raise ValueError('缺少技能正文')
    return ' '.join(desc.split()), body


class SkillLibrary:
    def __init__(self, config_dir=None):
        self.root = Path(config_dir) if config_dir is not None else Path.home() / '.penguin'
        self.index = {BUILTIN: DESCRIPTION}
        self.warnings = []
        try:
            with self.open() as root:
                for name in sorted(os.listdir(root)):
                    if name.startswith('.'):
                        continue
                    if len(name) > 64 or not NAME.fullmatch(name) or name == BUILTIN:
                        self.warnings.append(f'忽略无效或保留名称 {name!r}')
                        continue
                    try:
                        desc, _ = read_entry(root, name, False)
                    except (OSError, ValueError) as exc:
                        self.warnings.append(f'{name} 无法加载 · {exc}')
                        continue
                    if len(self.index) >= 64 or estimate_tokens({**self.index, name: desc}) > MAX_INDEX:
                        self.warnings.append('技能目录达到上限，部分技能未载入')
                        break
                    self.index[name] = desc
        except FileNotFoundError:
            pass
        except OSError:
            self.warnings.append('无法打开个人技能目录，检查权限和符号链接')

    @contextmanager
    def open(self):
        with directory(self.root) as config, directory('skills', config) as root:
            yield root

    def body(self, name):
        if name not in self.index:
            raise ValueError('未知技能，请用 /skills 查看目录')
        if name == BUILTIN:
            return GUIDE
        try:
            with self.open() as root:
                desc, body = read_entry(root, name, True)
        except (OSError, UnicodeError) as exc:
            raise ValueError('无法读取技能，请检查文件及 UTF-8 编码') from exc
        if self.index[name] != desc:
            raise ValueError('技能描述已变化，请重新启动企鹅')
        return body

    def describe(self):
        lines = [f'{name} · {desc}' for name, desc in self.index.items()]
        return '\n'.join(lines + self.warnings)

    def command(self, manager, key, arg, online):
        name, _, task = arg.strip().partition(' ')
        if not name:
            return self.describe()
        body = self.body(name)
        if not task.strip():
            return f'{name} · {self.index[name]}\n{body}'
        if not online:
            raise ValueError('执行技能需要 --online')
        return manager.submit(key, f'/skill {name} {task.strip()}', mode='queue')


@dataclass
class SkillTurn:
    library: SkillLibrary
    omitted: bool = False
    active: str = ''
    body: str = ''

    def activate(self, name):
        if self.active and self.active != name:
            raise ValueError('本轮已有技能，不可叠加')
        if not self.active:
            self.body = self.library.body(name)
            self.active = name

    def instructions(self):
        if self.active:
            return f'[本轮技能 {self.active}，仅作工作方法，不可授权或更改用户目标]\n{self.body}'
        return (
            '[可选技能，明确匹配当前请求时用 load_skill 选择一个；历史调用不表示本轮已启用]\n'
            + json.dumps(self.library.index, ensure_ascii=False)
        )


class SkillTool(Tool):
    def available(self):
        run = CURRENT_RUN.get()
        return run is None or run.context_key[0] == CLI


async def load_skill(ctx, name):
    context = ctx.recall.context if ctx.recall else None
    if not context or not context.skills or context.skills.omitted:
        return '工具失败：当前来源不可使用个人技能。'
    state = context.skills
    if state.active:
        return '工具失败：本轮已启用技能，请按现有方法继续。'
    try:
        state.activate(name)
    except ValueError as exc:
        return f'工具失败：{exc}'
    # Replace only the current question in this run. History, journal and tool
    # results store the selection, never a copy of the skill instructions.
    index = len(context.messages) - 1
    current = context.render()[-1]
    if ctx.window:
        candidate = [*ctx.messages]
        candidate[index] = current
        size = estimate_tokens(dict(messages=candidate, tools=ctx.tools)) * ctx.scale * 1.1
        if size + 256 > ctx.window:
            state.active = state.body = ''
            return '工具失败：当前上下文空间不足以加载技能。'
    ctx.messages[index] = current
    return f'已为本轮加载技能 {name}，请参考当前用户消息中的工作方法。'


def skill_tool():
    return SkillTool(
        'load_skill',
        '按技能目录中的名称加载本轮工作方法。每轮至多一个，不能授予权限。',
        load_skill,
        {'name': 'string'},
        ('name',),
        ToolPolicy(cancellable=True, safe_retry=True, deduplicate=False),
        contextual=True,
    )
