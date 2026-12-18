"""One request's model/tool loop. No session or channel dependencies."""
import asyncio
from dataclasses import dataclass, field
import inspect
import json
import time


@dataclass(frozen=True)
class Limits:
    models: int = 20
    tools: int = 50
    seconds: float = 180
    tokens: int = 100_000

    def __post_init__(self):
        if self.models < 2 or self.tools < 1 or self.seconds <= 0 or self.tokens < 2:
            raise ValueError('需至少两次模型调用、一次工具调用、正数秒和两个 Token')


@dataclass
class ExecutionBudget:
    limits: Limits
    started: float = field(default_factory=lambda: time.monotonic())
    models: int = 0
    tools: int = 0
    tokens: int = 0
    input_tokens: int | None = 0
    output_tokens: int | None = 0

    def record_tokens(self, choice, estimate):
        counts = choice.get('usage') or {}

        def count(key):
            value = counts.get(key)
            return value if isinstance(value, int) and value >= 0 else None

        incoming, outgoing = count('prompt_tokens'), count('completion_tokens')
        # Do not report a partial sum as a measured total.
        self.input_tokens = None if None in (self.input_tokens, incoming) else self.input_tokens + incoming
        self.output_tokens = None if None in (self.output_tokens, outgoing) else self.output_tokens + outgoing
        total = count('total_tokens') or choice.get('total_tokens')
        if not isinstance(total, int) or total <= 0:
            if incoming is not None and outgoing is not None:
                total = incoming + outgoing
            else:
                total = estimate + len(json.dumps(choice, ensure_ascii=False).encode())
        self.tokens += total

    def remaining(self, final=False):
        reserve = 0 if final else min(15, self.limits.seconds / 5)
        return self.limits.seconds - reserve - (time.monotonic() - self.started)

    def reason(self, *, before_model=False):
        if self.remaining() <= 0:
            return '时间'
        if self.tools >= self.limits.tools:
            return '工具调用次数'
        if self.tokens >= self.limits.tokens:
            return 'Token'
        if before_model and self.models >= self.limits.models - 1:
            return '模型调用次数'
        return None

    def allowance(self, messages, tools, final=False):
        # UTF-8 bytes are a conservative estimate for typical byte-based tokenizers.
        body = dict(messages=messages)
        if tools:
            body['tools'] = tools
        estimated = len(json.dumps(body, ensure_ascii=False).encode())
        available = self.limits.tokens - self.tokens - estimated
        if not final:
            # Leave room to resend the current context and generate a summary.
            available = (available - estimated - 2048) // 2
        return min(1024 if final else 4096, available), estimated


@dataclass(frozen=True)
class Result:
    text: str
    stop_reason: str = 'completed'


async def invoke(callback, *args, **kwargs):
    """Await async providers directly. Only blocking adapters need a worker."""
    if (inspect.iscoroutinefunction(callback)
            or inspect.iscoroutinefunction(getattr(callback, '__call__', None))):
        return await callback(*args, **kwargs)

    # A running thread cannot be cancelled. Keep the session locked until it
    # exits, discard its result, and propagate cancellation even on worker error.
    worker = asyncio.create_task(asyncio.to_thread(callback, *args, **kwargs))
    try:
        await asyncio.wait({worker})
    except asyncio.CancelledError:
        while not worker.done():
            try:
                await asyncio.wait({worker})
            except asyncio.CancelledError:
                continue
        if not worker.cancelled():
            worker.exception()
        raise
    result = worker.result()
    return await result if inspect.isawaitable(result) else result


class AgentLoop:
    def __init__(self, model, execute, tools, limits=Limits(), trace=print):
        self.model = model
        self.execute = execute
        self.tools = tools
        self.limits = limits
        self.trace = trace

    async def request(self, messages, budget, final=False):
        tools = [] if final else self.tools
        cap, estimate = budget.allowance(messages, tools, final)
        if cap <= 0:
            return None
        timeout = budget.remaining(final)
        if timeout <= 0:
            raise TimeoutError()
        budget.models += 1
        try:
            choice = await invoke(self.model, messages, tools=tools,
                                  timeout=min(60, timeout), max_tokens=cap)
        except Exception:
            budget.input_tokens = budget.output_tokens = None
            raise
        budget.record_tokens(choice, estimate)
        return choice

    @staticmethod
    def answer(choice):
        msg = choice['message']
        text = msg.get('content')
        if (choice.get('finish_reason') != 'stop' or msg.get('tool_calls')
                or not isinstance(text, str) or not text.strip()):
            raise ValueError('模型没有返回有效答案')
        return text

    async def finish(self, messages, budget, reason, failures):
        progress = (f'已达{reason}上限，执行了 {budget.tools} 次工具调用，'
                    f'其中 {failures} 次失败。')
        prompt = progress + '工具已停用。只根据已有证据总结进展，明确未完成事项。'
        if budget.remaining(True) > 0:
            try:
                choice = await self.request([*messages, dict(role='user', content=prompt)], budget, True)
                if choice and budget.remaining(True) > 0:
                    return Result(progress + '\n' + self.answer(choice), 'budget_exhausted')
            except (OSError, ValueError, KeyError, IndexError, TypeError, AttributeError, RuntimeError):
                pass
        return Result(progress + '未能生成总结。', 'budget_exhausted')

    async def run(self, context, budget=None):
        messages = list(context)
        budget = budget or ExecutionBudget(self.limits)
        failures = 0
        while True:
            reason = budget.reason(before_model=True)
            if reason:
                break
            try:
                choice = await self.request(messages, budget)
            except TimeoutError:
                if budget.remaining() > 0:
                    raise
                reason = '时间'
                break
            if choice is None:
                reason = 'Token'
                break
            if budget.remaining(True) <= 0:
                reason = '时间'
                break
            msg = choice['message']
            calls = msg.get('tool_calls') or []
            if not calls:
                return Result(self.answer(choice))
            if choice.get('finish_reason') not in ('stop', 'tool_calls'):
                raise ValueError('模型回复未正常结束，已停止。')
            if len(calls) > 5 or len({c['id'] for c in calls}) != len(calls):
                raise ValueError('调用过多或 ID 重复')
            messages.append(dict(role='assistant', content=msg.get('content'), tool_calls=calls))
            # Even a skipped call needs a matching tool message before finalization.
            for call in calls:
                reason = budget.reason()
                if reason:
                    observation = f'未执行：已达{reason}上限'
                else:
                    fn = call['function']
                    name, args = fn['name'], fn['arguments']
                    budget.tools += 1
                    observation = await invoke(self.execute, name, args)
                    failed = observation.startswith('工具失败')
                    failures += int(failed)
                    state = '失败' if failed else '返回'
                    self.trace(f'  第 {budget.models} 轮 · {name} {args[:160]} → {state} {len(observation)} 字符')
                messages.append(dict(role='tool', tool_call_id=call['id'], content=observation))
            if reason:
                break
        return await self.finish(messages, budget, reason, failures)
