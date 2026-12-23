"""One request's model/tool loop. No session or channel dependencies."""
import asyncio
from dataclasses import dataclass, replace
import inspect
import math

from budget import ContextBudget, ExecutionBudget, Limits, estimate_tokens
from loop_guard import LoopGuard, DEFAULT
from runtime import REASONS
from tool_registry import CallContext, ToolRegistry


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
    def __init__(self, model, execute, tools, limits=Limits(), trace=print, context=ContextBudget(), summary_model=None, policies=None):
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
        return self.execute.schemas() if isinstance(self.execute, ToolRegistry) else self._tools

    async def request(self, messages, budget, final=False, recall=None, run=None):
        tools = [] if final else self.tools
        if recall is not None:
            skills = recall.context.skills
            if not skills or skills.active or skills.omitted:
                tools = [t for t in tools if t['function']['name'] != 'load_skill']
        if not final and (warning := budget.warning()):
            self.trace(warning)
            messages = [*messages, dict(role='user', content=warning)]
        if recall is not None:
            suffix = messages[len(recall.context.messages):]
            messages = recall.project(messages, tools, self.context.window, budget.input_scale, self.trace)
            if not final and recall.compactor:
                if run:
                    run.at('COMPACTING')
                messages = await recall.compactor.prepare(self, recall.context, messages, suffix, budget)
                if reason := budget.reason(before_model=True):
                    raise CapacityExceeded(reason)
            if recall.context.memory.refresh():
                messages = recall.context.render() + suffix
        if run:
            run.check()
            if run.waiting and not final:
                return None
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
        budget.models += 1
        if not final:
            budget.iterations += 1
        phase = '收尾' if final else f'第 {budget.iterations} 轮'
        self.trace(f'  {phase} · 预计输入 {adjusted} Token · 最多输出 {cap}')
        try:
            if run:
                run.at('FINALIZING' if final else 'THINKING')
            request = invoke(self.model, messages, tools=tools, timeout=timeout, max_tokens=cap)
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
        if (choice.get('finish_reason') != 'stop' or msg.get('tool_calls')
                or not isinstance(text, str) or not text.strip()):
            raise ValueError('模型没有返回有效答案')
        return text

    async def finish(self, messages, budget, reason, failures, recall, run=None):
        if run:
            run.reason = REASONS.get(reason,'CONTEXT_LIMIT')
        if not budget.iterations:
            return Result(f'{reason}预算不足，未发送请求，本轮未保存。', 'budget_exhausted')
        guarded = reason in ('循环保护', '轮询等待')
        stop = 'loop_guard' if guarded else 'budget_exhausted'
        progress = (f'已达{reason}上限，执行了 {budget.tools} 次工具调用，'
                    f'其中 {failures} 次失败。')
        prompt = progress + '工具已停用。只根据已有证据总结进展，明确未完成事项。'
        if budget.remaining(True) > 0:
            try:
                choice = await self.request([*messages, dict(role='user', content=prompt)], budget, True, recall, run)
                if choice and budget.remaining(True) > 0:
                    return Result(progress + '\n' + self.answer(choice), stop)
            except (OSError, ValueError, KeyError, IndexError, TypeError, AttributeError, RuntimeError):
                pass
        return Result(progress + '未能生成总结。', stop, delivered=False)

    async def run(self, context, budget=None, *, recall=None, run=None):
        messages = list(context)
        raw = []
        result = await self._run(messages, budget or ExecutionBudget(self.limits), recall, raw, run)
        # Only tool exchanges are appended here. The request, history and
        # transient budget instructions must never become part of a new turn.
        exchanges = tuple({k: v for k, v in message.items() if k != 'reasoning_content'}
                          for message in raw)
        return replace(result, exchanges=exchanges)

    async def _execute(self, name, args, messages, budget, recall, identifier, op):
        if isinstance(self.execute, ToolRegistry):
            ctx = CallContext(recall, messages, self.tools, self.context.window,
                              budget.input_scale, self.trace, identifier, op)
            return await self.execute.dispatch(name, args, ctx, invoke)
        return await invoke(self.execute, name, args)

    async def _run(self, messages, budget, recall, raw, run):
        policies = self.policies
        if isinstance(self.execute, ToolRegistry):
            # Disabled tools must not run plugin hooks during loop detection either.
            policies = {name: policy if self.execute.allowed(name) else DEFAULT
                        for name, policy in (policies or {}).items()}
        guard = LoopGuard(policies)
        if run:
            run.restore_guard(guard)
        failures = 0
        while True:
            if run:
                run.inject(messages)
            reason = budget.reason(before_model=True)
            if reason:
                break
            try:
                request = messages
                if guard.notice:
                    request = [*messages, dict(role='user', content=guard.notice)]
                    guard.notice = ''
                choice = await self.request(request, budget, recall=recall, run=run)
                if run and choice is None:
                    continue
            except CapacityExceeded as exc:
                reason = str(exc)
                break
            except TimeoutError:
                if budget.remaining() > 0:
                    raise
                reason = '时间'
                break
            if budget.remaining(True) <= 0:
                reason = '时间'
                break
            msg = choice['message']
            calls = msg.get('tool_calls') or []
            if not calls:
                if run and run.waiting:
                    messages.append(dict(role='assistant',content=self.answer(choice)))
                    continue
                return Result(self.answer(choice))
            if choice.get('finish_reason') not in ('stop', 'tool_calls'):
                raise ValueError('模型回复未正常结束，已停止。')
            if len(calls) > 5 or len({c['id'] for c in calls}) != len(calls):
                raise ValueError('调用过多或 ID 重复')
            reply = dict(role='assistant', content=msg.get('content'), tool_calls=calls)
            if msg.get('reasoning_content'):
                reply['reasoning_content'] = msg['reasoning_content']
            messages.append(reply)
            raw.append(reply)
            ops = run.plan(reply) if run else []
            guard.begin_round(budget.iterations)
            # Pair every ID, even skipped calls. Only raw results enter history.
            for index, call in enumerate(calls):
                if run:
                    run.check()
                reason = reason or budget.reason()
                fn = call['function']
                name, args = fn['name'], fn['arguments']
                if not reason:
                    ticket, blocked = guard.before_call(name, args)
                    if ticket.policy.polling:
                        delay = guard.poll_delay(ticket)
                        if delay is None:
                            reason = '轮询等待'
                        elif delay >= budget.remaining():
                            reason = '时间'
                        elif delay:
                            if run:
                                run.at('POLLING')
                            await asyncio.sleep(delay)
                            reason = budget.reason()
                            if guard.poll_delay(ticket) is None:
                                reason = '轮询等待'
                if reason:
                    observation = display = f'未执行：已达{reason}上限'
                elif blocked:
                    observation = '未执行：循环保护阻止了重复操作。'
                    display = blocked
                    self.trace(f'  第 {budget.iterations} 轮 · {name} → 循环保护阻止')
                else:
                    budget.tools += 1
                    if run and not isinstance(self.execute, ToolRegistry):
                        run.start_tool(ops[index],ticket.policy)
                    observation = await self._execute(name, args, messages, budget, recall, call['id'],
                                                      ops[index] if run else None)
                    failed = observation.startswith('工具失败')
                    failures += int(failed)
                    if run:
                        state = 'FAILED' if failed else 'SUCCEEDED'
                        if run.current_op is None:
                            state = 'SKIPPED'
                        run.record(ops[index], state, observation,
                                   f'{recall.key}:{len(raw)}')
                    ref, display = None, observation
                    if recall is not None:
                        policy = ticket.policy
                        dedup = (policy.deduplicate and not failed and not policy.side_effect
                                 and any(t['function']['name'] == 'recall_tool_result' for t in self.tools))
                        ref, display = recall.remember(len(raw), observation, dedup)
                    warning = guard.after_call(ticket, observation, failed, ref)
                    if warning:
                        display += '\n[循环提醒] ' + warning
                        self.trace('  ' + warning)
                    state = '失败' if failed else '返回'
                    self.trace(f'  第 {budget.iterations} 轮 · {name} → {state} {len(observation)} 字符')
                if run and (reason or blocked):
                    run.record(ops[index], 'CANCELLED', observation)
                raw.append(dict(role='tool', tool_call_id=call['id'], content=observation))
                messages.append(dict(role='tool', tool_call_id=call['id'], content=display))
            if reason:
                break
            stalled = guard.end_round()
            if run:
                run.save_guard()
            if stalled:
                reason = '循环保护'
                break
        return await self.finish(messages, budget, reason, failures, recall, run)
