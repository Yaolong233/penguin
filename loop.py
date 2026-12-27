"""One request's model/tool loop. No session or channel dependencies."""

import asyncio
from dataclasses import dataclass, replace
import inspect
import math
from typing import Protocol, runtime_checkable

from budget import ContextBudget, ExecutionBudget, Limits, estimate_tokens
from loop_guard import LoopGuard, DEFAULT
from provider import validate_choice
from runtime import REASONS
from tool_registry import CallContext, ToolResult


@runtime_checkable
class ToolExecutor(Protocol):
    def schemas(self): ...
    def allowed(self, name): ...
    async def dispatch(self, name, raw, context, invoke): ...


class CapacityExceeded(ValueError):
    """No room for a response under the configured limits."""


@dataclass(frozen=True)
class Result:
    text: str
    stop_reason: str = 'completed'
    exchanges: tuple[dict, ...] = ()
    delivered: bool = True


async def invoke(callback, /, *args, **kwargs):
    """Await async providers directly. Only blocking adapters need a worker."""
    if inspect.iscoroutinefunction(callback) or inspect.iscoroutinefunction(
        getattr(callback, '__call__', None)
    ):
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
    def __init__(
        self,
        model,
        execute,
        tools,
        limits=Limits(),
        trace=print,
        context=ContextBudget(),
        summary_model=None,
        policies=None,
    ):
        self.policies = policies
        self.summary_model = summary_model or model
        self.context = context
        self.model = model
        self.execute = execute
        self._tools = tools
        self.limits = limits
        self.trace = trace

    @property
    def tools(self):
        return self.execute.schemas() if issubclass(type(self.execute), ToolExecutor) else self._tools

    async def _prepare(self, messages, budget, final, recall, run):
        tools = [] if final else self.tools
        if recall is not None:
            skills = recall.context.skills
            if not skills or skills.active or skills.omitted:
                tools = [t for t in tools if t['function']['name'] != 'load_skill']
        if not final and (warning := budget.warning()):
            self.trace(warning)
            messages = [*messages, dict(role='user', content=warning)]
        if recall is not None:
            suffix = messages[len(recall.context.messages) :]
            messages = recall.project(messages, tools, self.context.window, budget.input_scale, self.trace)
            if not final and recall.compactor:
                if run:
                    run.at('COMPACTING')
                messages = await recall.compactor.prepare(self, recall.context, messages, suffix, budget)
                if reason := budget.reason(before_model=True):
                    raise CapacityExceeded(reason)
            if recall.context.memory.refresh():
                messages = recall.context.render() + suffix
        if run and run.team:
            messages = run.team.annotate(messages)
        return messages, tools

    def _capacity(self, messages, tools, budget, final):
        body = dict(messages=messages)
        if tools:
            body['tools'] = tools
        estimate = estimate_tokens(body)
        # Calibrate only within this turn, never across providers or sessions.
        adjusted = math.ceil(estimate * budget.input_scale)
        reserved = math.ceil(adjusted * 1.1)
        cap = self.context.output_cap(reserved, final)
        if cap <= 0:
            raise CapacityExceeded('上下文')
        cap = budget.limit_output(cap, reserved)
        if cap <= 0:
            raise CapacityExceeded('Token')
        timeout = budget.remaining(final)
        if timeout <= 0:
            raise TimeoutError()
        return estimate, adjusted, cap, timeout

    async def request(self, messages, budget, final=False, recall=None, run=None):
        messages, tools = await self._prepare(messages, budget, final, recall, run)
        if run:
            run.check()
            if run.waiting and not final:
                return None
        estimate, adjusted, cap, timeout = self._capacity(messages, tools, budget, final)
        budget.models += 1
        if not final:
            budget.iterations += 1
        phase = '收尾' if final else f'第 {budget.iterations} 轮'
        self.trace(f'  {phase} · 预计输入 {adjusted} Token · 最多输出 {cap}')
        try:
            if run:
                run.at('FINALIZING' if final else 'THINKING')
            model = run.team.generate if run and run.team else self.model
            request = invoke(model, messages, tools=tools, timeout=timeout, max_tokens=cap)
            choice = await run.generate(request) if run else await request
            if run:
                run.check()
                if choice is None:
                    return None
        except (Exception, asyncio.CancelledError):
            budget.usage.incomplete = True
            raise
        incoming = budget.usage.record(choice, adjusted)
        if incoming:
            budget.input_scale = max(1.0, incoming / estimate)
        # A provider may return a stale tool plan even after cancellation.
        return None if run and run.redirected else choice

    @staticmethod
    def answer(choice):
        msg = choice['message']
        text = msg.get('content')
        if (
            choice.get('finish_reason') != 'stop'
            or msg.get('tool_calls')
            or not isinstance(text, str)
            or not text.strip()
        ):
            raise ValueError('模型没有返回有效答案')
        return text

    async def finish(self, messages, budget, reason, failures, recall, run=None):
        if run:
            run.reason = REASONS.get(reason, 'CONTEXT_LIMIT')
        if not budget.iterations:
            return Result(f'{reason}预算不足，未发送请求，本轮未保存。', 'budget_exhausted')
        guarded = reason in ('循环保护', '轮询等待')
        stop = 'loop_guard' if guarded else 'budget_exhausted'
        progress = f'已达{reason}上限，执行了 {budget.tools} 次工具调用，其中 {failures} 次失败。'
        prompt = progress + '工具已停用。只根据已有证据总结进展，明确未完成事项。'
        if budget.remaining(True) > 0:
            try:
                choice = await self.request(
                    [*messages, dict(role='user', content=prompt)], budget, True, recall, run
                )
                if choice and budget.remaining(True) > 0:
                    return Result(progress + '\n' + self.answer(choice), stop)
            except (OSError, ValueError, KeyError, IndexError, TypeError, AttributeError, RuntimeError):
                pass
        return Result(progress + '未能生成总结。', stop, delivered=False)

    async def run(self, context, budget=None, *, recall=None, run=None):
        messages = list(context)
        raw = []
        try:
            result = await self._run(messages, budget or ExecutionBudget(self.limits), recall, raw, run)
        finally:
            if run and run.team:
                await run.team.close()
        # Only tool exchanges are appended here. The request, history and
        # transient budget instructions must never become part of a new turn.
        exchanges = tuple({k: v for k, v in message.items() if k != 'reasoning_content'} for message in raw)
        return replace(result, exchanges=exchanges)

    async def _execute(self, name, args, messages, budget, recall, identifier, op):
        if issubclass(type(self.execute), ToolExecutor):
            ctx = CallContext(
                recall,
                messages,
                self.tools,
                self.context.window,
                budget.input_scale,
                self.trace,
                identifier,
                op,
            )
            return await self.execute.dispatch(name, args, ctx, invoke)
        return ToolResult.adapt(await invoke(self.execute, name, args))

    async def _next_choice(self, messages, budget, recall, run, guard):
        if guard.notice:
            messages = [*messages, dict(role='user', content=guard.notice)]
            guard.notice = ''
        try:
            choice = await self.request(messages, budget, recall=recall, run=run)
        except TimeoutError as exc:
            if budget.remaining() > 0:
                raise
            raise CapacityExceeded('时间') from exc
        if not (run and choice is None) and budget.remaining(True) <= 0:
            raise CapacityExceeded('时间')
        return choice

    async def _run(self, messages, budget, recall, raw, run):
        batch = ToolBatch(self, self._guard(run), messages, raw, budget, recall, run)
        while True:
            if run:
                run.inject(messages)
                if run.team:
                    run.team.advance()
                    if not run.team.defer or budget.reason(before_model=True):
                        await run.team.collect()
                    run.team.defer = False
                    if run.waiting:
                        continue
            reason = budget.reason(before_model=True)
            if reason:
                break
            try:
                choice = await self._next_choice(messages, budget, recall, run, batch.guard)
            except CapacityExceeded as exc:
                reason = str(exc)
                break
            if run and choice is None:
                continue
            # Injected model callables may not use the built-in HTTP transport.
            msg = validate_choice(choice)['message']
            calls = msg.get('tool_calls') or []
            if not calls:
                if run and run.waiting:
                    messages.append(dict(role='assistant', content=self.answer(choice)))
                    continue
                if run and run.team and run.team.pending():
                    continue
                return Result(self.answer(choice))
            reason = await batch.execute(msg)
            if reason:
                break
        if run and run.team and run.team.pending():
            await run.team.collect()
        return await self.finish(messages, budget, reason, batch.failures, recall, run)

    def _guard(self, run):
        policies = self.policies
        if issubclass(type(self.execute), ToolExecutor):
            # Disabled tools must not run plugin hooks during loop detection either.
            policies = {
                name: policy if self.execute.allowed(name) else DEFAULT
                for name, policy in (policies or {}).items()
            }
        guard = LoopGuard(policies)
        if run:
            run.restore_guard(guard)
        return guard


@dataclass
class ToolBatch:
    """Per-turn state for executing validated plans and pairing every tool ID."""

    loop: AgentLoop
    guard: LoopGuard
    messages: list
    raw: list
    budget: ExecutionBudget
    recall: object
    run: object
    failures: int = 0

    async def execute(self, msg):
        calls = msg['tool_calls']
        reply = dict(role='assistant', content=msg.get('content'), tool_calls=calls)
        if msg.get('reasoning_content'):
            reply['reasoning_content'] = msg['reasoning_content']
        self.messages.append(reply)
        self.raw.append(reply)
        ops = self.run.plan(reply) if self.run else [None] * len(calls)
        self.guard.begin_round(self.budget.iterations)
        reason = None
        for call, op in zip(calls, ops, strict=True):
            if self.run:
                self.run.check()
            reason, observation, display = await self._call(call, op, reason or self.budget.reason())
            # Persist original observations only. Warnings and deduplication are transient.
            self.raw.append(dict(role='tool', tool_call_id=call['id'], content=observation))
            self.messages.append(dict(role='tool', tool_call_id=call['id'], content=display))
        if reason:
            return reason
        stalled = self.guard.end_round()
        if self.run:
            self.run.save_guard()
        return '循环保护' if stalled else None

    async def _poll(self, ticket):
        if not ticket.policy.polling:
            return None
        delay = self.guard.poll_delay(ticket)
        if delay is None:
            return '轮询等待'
        if delay >= self.budget.remaining():
            return '时间'
        if delay:
            if self.run:
                self.run.at('POLLING')
            await asyncio.sleep(delay)
            return '轮询等待' if self.guard.poll_delay(ticket) is None else self.budget.reason()

    async def _call(self, call, op, reason):
        fn = call['function']
        name, args = fn['name'], fn['arguments']
        if not reason:
            ticket, blocked = self.guard.before_call(name, args)
            reason = await self._poll(ticket)
            if not reason and not blocked:
                self.budget.tools += 1
                if self.run and not issubclass(type(self.loop.execute), ToolExecutor):
                    self.run.start_tool(op, ticket.policy)
                result = await self.loop._execute(
                    name, args, self.messages, self.budget, self.recall, call['id'], op
                )
                return None, result.text, self._record(name, op, ticket, result)
        if reason:
            observation = display = f'未执行：已达{reason}上限'
        else:
            observation = '未执行：循环保护阻止了重复操作。'
            display = blocked
            self.loop.trace(f'  第 {self.budget.iterations} 轮 · {name} → 循环保护阻止')
        if self.run:
            self.run.record(op, 'CANCELLED', observation)
        return reason, observation, display

    def _record(self, name, op, ticket, result):
        observation, failed = result.text, result.failed
        self.failures += int(failed)
        if self.run:
            state = 'FAILED' if failed else 'SUCCEEDED'
            if self.run.current_op is None:
                state = 'SKIPPED'
            self.run.record(op, state, observation, f'{self.recall.key}:{len(self.raw)}')
        ref, display = None, observation
        if self.recall is not None:
            policy = ticket.policy
            dedup = (
                policy.deduplicate
                and not failed
                and not policy.side_effect
                and any(t['function']['name'] == 'recall_tool_result' for t in self.loop.tools)
            )
            ref, display = self.recall.remember(len(self.raw), observation, dedup)
        warning = self.guard.after_call(ticket, observation, failed, ref)
        if warning:
            display += '\n[循环提醒] ' + warning
            self.loop.trace('  ' + warning)
        state = '失败' if failed else '返回'
        self.loop.trace(f'  第 {self.budget.iterations} 轮 · {name} → {state} {len(observation)} 字符')
        return display
