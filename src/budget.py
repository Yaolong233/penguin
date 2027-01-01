"""Single-request capacity, per-turn limits and provider accounting."""
from dataclasses import dataclass, field
import json
import math
import time


@dataclass(frozen=True)
class Limits:
    iterations: int = 100
    tools: int | None = None
    seconds: float | None = None
    tokens: int | None = None

    def __post_init__(self):
        for name, value in [('迭代', self.iterations), ('工具', self.tools), ('Token', self.tokens)]:
            if value is None and name != '迭代':
                continue
            if type(value) is not int or value < 1:
                raise ValueError(f'{name}上限必须是正整数')
        if self.seconds is not None and (not math.isfinite(self.seconds) or self.seconds <= 0):
            raise ValueError('时间上限必须是有限正数')


def estimate_tokens(value):
    data = json.dumps(value, ensure_ascii=False, separators=(',', ':')).encode()
    return (len(data) + 3) // 4


@dataclass(frozen=True)
class ContextBudget:
    window: int | None = None

    def __post_init__(self):
        if self.window is not None and self.window < 1:
            raise ValueError('上下文窗口必须大于零')

    def output_cap(self, estimated_input, final):
        cap = 1024 if final else 4096
        if self.window is not None:
            cap = min(cap, self.window - estimated_input)
        return cap


# Frozen defaults are safe to share across agents and adapters.
DEFAULT_LIMITS = Limits()
DEFAULT_CONTEXT = ContextBudget()


def count(value):
    return value if type(value) is int and value >= 0 else None


def add_known(previous, current):
    return None if previous is None or current is None else previous + current


@dataclass
class TokenUsage:
    # Unknown breakdowns must not appear as complete measured totals.
    input_tokens: int | None = 0
    output_tokens: int | None = 0
    cached_tokens: int | None = 0
    reasoning_tokens: int | None = 0
    total: int = 0
    estimated: bool = False
    incomplete: bool = False

    def record(self, choice, estimated_input):
        usage = choice.get('usage') or {}
        incoming = count(usage.get('prompt_tokens'))
        outgoing = count(usage.get('completion_tokens'))
        cached = count(usage.get('prompt_cache_hit_tokens'))
        if cached is None:
            cached = count((usage.get('prompt_tokens_details') or {}).get('cached_tokens'))
        reasoning = count((usage.get('completion_tokens_details') or {}).get('reasoning_tokens'))
        self.input_tokens = add_known(self.input_tokens, incoming)
        self.output_tokens = add_known(self.output_tokens, outgoing)
        self.cached_tokens = add_known(self.cached_tokens, cached)
        self.reasoning_tokens = add_known(self.reasoning_tokens, reasoning)

        total = count(usage.get('total_tokens')) or count(choice.get('total_tokens'))
        if not total:
            if incoming is None or outgoing is None:
                self.estimated = True
            total = ((incoming if incoming is not None else estimated_input)
                     + (outgoing if outgoing is not None else estimate_tokens(choice['message'])))
        self.total += total
        return incoming


@dataclass
class ExecutionBudget:
    limits: Limits
    started: float = field(default_factory=lambda: time.monotonic())
    iterations: int = 0
    models: int = 0
    tools: int = 0
    usage: TokenUsage = field(default_factory=TokenUsage)
    input_scale: float = 1.0
    warned: set[tuple[str, int]] = field(default_factory=set)

    def remaining(self, final=False):
        if self.limits.seconds is None:
            return math.inf
        reserve = 0 if final else min(15, self.limits.seconds / 5)
        return self.limits.seconds - reserve - (time.monotonic() - self.started)

    def reason(self, *, before_model=False):
        if self.remaining() <= 0:
            return '时间'
        if self.limits.tools is not None and self.tools >= self.limits.tools:
            return '工具调用次数'
        if self.limits.tokens is not None and self.usage.total >= self.limits.tokens:
            return 'Token'
        if before_model and self.iterations >= self.limits.iterations:
            return '迭代次数'
        return None

    def warning(self):
        limits = [('迭代', self.iterations, self.limits.iterations),
                  ('工具调用', self.tools, self.limits.tools),
                  ('Token', self.usage.total, self.limits.tokens)]
        if self.limits.seconds is not None:
            limits.append(('时间', time.monotonic() - self.started, self.limits.seconds))
        notes = []
        for name, used, limit in limits:
            if limit is None:
                continue
            for percent, action in [(95, '请准备收尾'), (80, '请优先完成核心目标')]:
                if (name, percent) in self.warned:
                    break
                if used * 100 >= limit * percent:
                    self.warned.add((name, percent))
                    notes.append(f'{name}已达到 {percent}% 阈值（{used:g}/{limit:g}）。{action}。')
                    break
        return '[执行预算] ' + ' '.join(notes) if notes else None

    def limit_output(self, cap, estimated_input):
        if self.limits.tokens is None:
            return cap
        return min(cap, self.limits.tokens - self.usage.total - estimated_input)
