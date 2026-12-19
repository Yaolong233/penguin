"""One request's model/tool loop. No session or channel dependencies."""
import asyncio
from dataclasses import dataclass, replace
import inspect
import json
import math

from budget import ContextBudget, ExecutionBudget, Limits, estimate_tokens


class CapacityExceeded(ValueError):
    """No room for a response under the configured limits."""


@dataclass(frozen=True)
class Result:
    text: str
    stop_reason: str = 'completed'
    exchanges: tuple[dict, ...] = ()
    delivered: bool = True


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
    def __init__(self, model, execute, tools, limits=Limits(), trace=print, context=ContextBudget(), summary_model=None):
        self.summary_model = summary_model or model
        self.context = context
        self.model = model
        self.execute = execute
        self.tools = tools
        self.limits = limits
        self.trace = trace

    async def request(self, messages, budget, final=False, recall=None):
        tools = [] if final else self.tools
        if not final and (warning := budget.warning()):
            self.trace(warning)
            messages = [*messages, dict(role='user', content=warning)]
        if recall is not None:
            suffix = messages[len(recall.context.messages):]
            messages = recall.project(messages, tools, self.context.window, budget.input_scale, self.trace)
            if not final and recall.compactor:
                messages = await recall.compactor.prepare(self, recall.context, messages, suffix, budget)
                if reason := budget.reason(before_model=True):
                    raise CapacityExceeded(reason)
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
            choice = await invoke(self.model, messages, tools=tools,
                                  timeout=timeout, max_tokens=cap)
        except (Exception, asyncio.CancelledError):
            budget.usage.incomplete = True
            raise
        incoming = budget.usage.record(choice, adjusted)
        if incoming:
            budget.input_scale = max(1.0, incoming / estimate)
        return choice

    @staticmethod
    def answer(choice):
        msg = choice['message']
        text = msg.get('content')
        if (choice.get('finish_reason') != 'stop' or msg.get('tool_calls')
                or not isinstance(text, str) or not text.strip()):
            raise ValueError('模型没有返回有效答案')
        return text

    async def finish(self, messages, budget, reason, failures, recall):
        if not budget.iterations:
            return Result(f'{reason}预算不足，未发送请求，本轮未保存。', 'budget_exhausted')
        progress = (f'已达{reason}上限，执行了 {budget.tools} 次工具调用，'
                    f'其中 {failures} 次失败。')
        prompt = progress + '工具已停用。只根据已有证据总结进展，明确未完成事项。'
        if budget.remaining(True) > 0:
            try:
                choice = await self.request([*messages, dict(role='user', content=prompt)], budget, True, recall)
                if choice and budget.remaining(True) > 0:
                    return Result(progress + '\n' + self.answer(choice), 'budget_exhausted')
            except (OSError, ValueError, KeyError, IndexError, TypeError, AttributeError, RuntimeError):
                pass
        return Result(progress + '未能生成总结。', 'budget_exhausted', delivered=False)

    async def run(self, context, budget=None, *, recall=None):
        messages = list(context)
        start = len(messages)
        result = await self._run(messages, budget or ExecutionBudget(self.limits), recall)
        # Only tool exchanges are appended here. The request, history and
        # transient budget instructions must never become part of a new turn.
        exchanges = tuple({k: v for k, v in message.items() if k != 'reasoning_content'}
                          for message in messages[start:])
        return replace(result, exchanges=exchanges)

    async def _run(self, messages, budget, recall):
        failures = 0
        while True:
            reason = budget.reason(before_model=True)
            if reason:
                break
            try:
                choice = await self.request(messages, budget, recall=recall)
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
                return Result(self.answer(choice))
            if choice.get('finish_reason') not in ('stop', 'tool_calls'):
                raise ValueError('模型回复未正常结束，已停止。')
            if len(calls) > 5 or len({c['id'] for c in calls}) != len(calls):
                raise ValueError('调用过多或 ID 重复')
            reply = dict(role='assistant', content=msg.get('content'), tool_calls=calls)
            if msg.get('reasoning_content'):
                reply['reasoning_content'] = msg['reasoning_content']
            messages.append(reply)
            # Even a skipped call needs a matching tool message before finalization.
            for call in calls:
                reason = budget.reason()
                if reason:
                    observation = f'未执行：已达{reason}上限'
                else:
                    fn = call['function']
                    name, args = fn['name'], fn['arguments']
                    budget.tools += 1
                    if name == 'recall_history' and recall is not None and recall.compactor:
                        try:
                            observation = recall.compactor.retrieve(**json.loads(args))
                        except (TypeError, ValueError):
                            observation = '工具失败：归档不可用或检索参数无效。'
                    elif name == 'recall_tool_result' and recall is not None:
                        # SQLite belongs to the event-loop thread, not the workspace worker.
                        current = recall.project(messages, self.tools, self.context.window,
                                                 budget.input_scale, self.trace)
                        observation = recall.read(args, current, self.tools, self.context.window,
                                                  budget.input_scale, call['id'])
                    else:
                        observation = await invoke(self.execute, name, args)
                    failed = observation.startswith('工具失败')
                    failures += int(failed)
                    state = '失败' if failed else '返回'
                    self.trace(f'  第 {budget.iterations} 轮 · {name} {args[:160]} → {state} {len(observation)} 字符')
                messages.append(dict(role='tool', tool_call_id=call['id'], content=observation))
            if reason:
                break
        return await self.finish(messages, budget, reason, failures, recall)
