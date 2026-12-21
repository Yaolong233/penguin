"""Request-local tool repetition detection. No model, storage or channel dependencies."""
from collections import deque
from dataclasses import dataclass
from enum import Enum
import hashlib
import json
import math
from pathlib import Path
import time
from typing import Callable


class Progress(Enum):
    PROGRESS = 'progress'
    NO_PROGRESS = 'no_progress'
    UNKNOWN = 'unknown'


@dataclass(frozen=True)
class Polling:
    initial: float = 2
    maximum: float = 30
    timeout: float = 300

    def __post_init__(self):
        if not (0 < self.initial <= self.maximum and self.timeout > 0
                and math.isfinite(self.maximum) and math.isfinite(self.timeout)):
            raise ValueError('轮询间隔和超时必须是有限正数')


@dataclass(frozen=True)
class ToolPolicy:
    """Optional per-tool hooks. Normalizers return JSON-compatible values.

    progress(args, raw_text, failed, seen) returns a Progress value.
    resources(args) and changed_resources(args, raw_text) return resource keys.
    """
    warn: int = 3
    failure_warn: int = 2
    block: int = 5
    failure_block: int = 5
    cycle_warn: int = 3
    cycle_block: int = 5
    stagnant_warn: int = 4
    normalize_arguments: Callable | None = None
    normalize_result: Callable | None = None
    progress: Callable | None = None
    resources: Callable | None = None
    changed_resources: Callable | None = None
    polling: Polling | None = None
    cancellable: bool = False
    safe_retry: bool = False
    terminate: Callable | None = None
    side_effect: bool = False
    deduplicate: bool = True

    def __post_init__(self):
        for warn, block, maximum in ((self.warn, self.block, 33),
                                     (self.failure_warn, self.failure_block, 33),
                                     (self.cycle_warn, self.cycle_block, 9)):
            if type(warn) is not int or type(block) is not int or not 2 <= warn < block <= maximum:
                raise ValueError('循环阈值需满足 2 ≤ 提醒 < 阻止，并适合 32 次调用窗口')
        if type(self.stagnant_warn) is not int or not 2 <= self.stagnant_warn <= 32:
            raise ValueError('无进展提醒阈值应为 2 到 32')


def file_args(args):
    return {'start': 1, **args, 'path': str(Path(args['path']))}


def search_args(args):
    return {**args, 'query': args.get('query', '').casefold()}


DEFAULT = ToolPolicy()
POLICIES = {
    'read_file': ToolPolicy(cancellable=True, safe_retry=True, normalize_arguments=file_args,
                            resources=lambda a: ('file:' + str(Path(a['path'])),)),
    'find_files': ToolPolicy(cancellable=True, safe_retry=True, normalize_arguments=search_args, resources=lambda a: ('workspace',)),
    'recall_tool_result': ToolPolicy(cancellable=True, safe_retry=True, deduplicate=False),
    'recall_history': ToolPolicy(cancellable=True, safe_retry=True, deduplicate=False),
}


def digest(value):
    data = json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(',', ':'))
    return hashlib.sha256(data.encode()).digest()


@dataclass(frozen=True)
class Call:
    name: str
    args: dict
    key: bytes
    policy: ToolPolicy
    resources: frozenset
    probe: bool = False


@dataclass(frozen=True)
class Record:
    call: Call
    result: bytes
    failed: bool
    ref: str | None

    @property
    def signature(self):
        return self.call.key, self.result


@dataclass
class PollState:
    deadline: float
    ready: float = 0
    delay: float = 0
    last: bytes | None = None


@dataclass
class Block:
    reason: str
    count: int
    record: Record
    iteration: int


def cycles(history, policy):
    """Return the shortest nontrivial repeating suffix, including result changes."""
    for period in range(2, 5):
        pattern = history[-period:]
        if len(pattern) < period or len({x[0] for x in pattern}) == 1:
            continue
        laps = 1
        while history[-(laps+1)*period:-laps*period] == pattern:
            laps += 1
        if laps >= policy.cycle_warn:
            return period, laps
    return 0, 0


class LoopGuard:
    def __init__(self, policies=None, clock=time.monotonic):
        self.policies = {**POLICIES, **(policies or {})}
        self.clock = clock
        self.history = deque(maxlen=32)
        self.blocked = {}
        self.polls = {}
        self.observing = None
        self.stalls = self.rounds = 0
        self.iteration = 0
        self.outcomes = []
        self.notice = ''

    def begin_round(self, iteration):
        self.iteration = iteration
        self.outcomes.clear()

    def end_round(self):
        if self.observing is None or not self.outcomes:
            return False
        if Progress.PROGRESS in self.outcomes:
            self.observing = None
            self.notice = ''
            self.stalls = self.rounds = 0
        elif self.iteration > self.observing:
            self.rounds += 1
            if Progress.UNKNOWN not in self.outcomes:
                self.stalls += 1
        return self.stalls >= 3 or self.rounds >= 6

    def _pattern(self, key, policy):
        if not self.history:
            return None
        last = self.history[-1]
        if last.call.key == key:
            count = self._streak(last) + 1
            if count >= (policy.failure_block if last.failed else policy.block):
                return Block('repeated_failure' if last.failed else 'identical_call',
                             count, last, self.iteration)
        # Predict only the start of the next lap, after complete identical laps.
        seq = [r.signature for r in self.history]
        period, laps = cycles(seq, policy)
        if period and laps + 1 >= policy.cycle_block and seq[-period][0] == key:
            return Block('cycle', laps + 1, self.history[-period], self.iteration)
        return None

    def before_call(self, name, arguments):
        policy = self.policies.get(name, DEFAULT)
        try:
            args = json.loads(arguments)
        except (ValueError, TypeError):
            args = None
        normalized = arguments
        resources = frozenset()
        if isinstance(args, dict):
            normalized = args
            try:
                if policy.normalize_arguments:
                    normalized = policy.normalize_arguments(args.copy())
                if policy.resources:
                    resources = frozenset(policy.resources(args.copy()))
            except (KeyError, ValueError, TypeError, AttributeError):
                normalized = args
        key = digest([name, normalized])
        block = self.blocked.get(key)
        call = Call(name, args if isinstance(args, dict) else {}, key, policy, resources,
                    block is not None and self.iteration > block.iteration + 2)
        if policy.polling:
            self.polls.setdefault(key, PollState(self.clock() + policy.polling.timeout))
            return call, None
        if not block:
            block = self._pattern(key, policy)
        if not block or call.probe:
            return call, None
        self.blocked[key] = block
        self.outcomes.append(Progress.NO_PROGRESS)
        if self.observing is None:
            self.observing = self.iteration
            self.notice = ('[运行时提醒] 检测到重复调用，请换策略或总结。后续明确无进展累计 3 轮'
                           '或观察满 6 轮会收尾。')
        return call, json.dumps(dict(status='blocked', executed=False, tool=name,
                                     reason=block.reason, repeat_count=block.count,
                                     last_result_ref=block.record.ref,
                                     suggestions=['复用已有结果', '尝试不同方法或总结进展']),
                                ensure_ascii=False)

    def poll_delay(self, call):
        state = self.polls[call.key]
        now = self.clock()
        if max(now, state.ready) >= state.deadline:
            return None
        return max(0, state.ready - now)

    def _streak(self, record):
        count = 0
        for old in reversed(self.history):
            if old.signature != record.signature:
                break
            count += 1
        return count

    def invalidate(self, resources):
        changed = set(resources)
        if not changed:
            return
        # A state change breaks the old sequence. Keep unrelated blocks.
        for key, block in list(self.blocked.items()):
            if changed.intersection(block.record.call.resources):
                del self.blocked[key]
        # Keep the most recent uninterrupted suffix for pattern detection.
        for index in range(len(self.history)-1, -1, -1):
            if changed.intersection(self.history[index].call.resources):
                for _ in range(index+1):
                    self.history.popleft()
                break

    def after_call(self, call, text, failed, ref=None):
        policy = call.policy
        normalized = policy.normalize_result(text) if policy.normalize_result else text
        record = Record(call, digest([failed, normalized]), failed, ref)
        if policy.polling:
            state = self.polls[call.key]
            state.delay = (min(state.delay * 2, policy.polling.maximum) if state.last == record.result
                           else policy.polling.initial)
            state.last = record.result
            state.ready = self.clock() + state.delay
            return ''
        seen = any(r.call.name == call.name and r.result == record.result for r in self.history)
        if call.probe and self.blocked[call.key].record.result == record.result:
            seen = True
        if policy.progress:
            outcome = Progress(policy.progress(call.args, text, failed, seen))
        elif failed:
            outcome = Progress.NO_PROGRESS
        elif policy.side_effect:
            outcome = Progress.PROGRESS
        elif not text.strip() or text.startswith(('没有匹配的', '无可读行')):
            outcome = Progress.UNKNOWN
        else:
            outcome = Progress.NO_PROGRESS if seen else Progress.PROGRESS
        self.outcomes.append(outcome)
        if call.probe:
            if outcome == Progress.PROGRESS:
                del self.blocked[call.key]
            else:
                block = self.blocked[call.key]
                block.iteration = self.iteration
                block.record = record
        if not failed and policy.changed_resources:
            self.invalidate(policy.changed_resources(call.args, text))
        self.history.append(record)
        count = self._streak(record)
        if count == (policy.failure_warn if failed else policy.warn):
            return f'连续 {count} 次相同调用和结果，请改变策略或使用已有结果。'
        period, laps = cycles([r.signature for r in self.history], policy)
        if (period and laps == policy.cycle_warn
                and not cycles([r.signature for r in self.history][:-1], policy)[0]):
            return f'长度 {period} 的调用序列已重复 {laps} 次，请换一种方法。'
        same = {r.call.key for r in list(self.history)[:-1]
                if r.call.name == call.name and r.result == record.result}
        if (len(same) + 1 == policy.stagnant_warn and call.key not in same
                and not failed and not policy.side_effect):
            return '不同参数多次获得相同结果，请检查是否需要换一种方法。'
        return ''

    def snapshot(self):
        # Store only bounded fingerprints, not tool payloads or callback objects.
        def pack(r):
            return [r.call.name, r.call.key.hex(), sorted(r.call.resources), r.result.hex(),
                    r.failed, r.ref]
        return dict(history=[pack(r) for r in self.history],
                    blocks=[[b.reason,b.count,pack(b.record),b.iteration-self.iteration]
                            for b in self.blocked.values()],
                    watching=self.observing is not None, rounds=self.rounds, stalls=self.stalls)

    def restore(self, state):
        def unpack(row):
            name,key,resources,result,failed,ref = row
            call = Call(name, {}, bytes.fromhex(key), self.policies.get(name,DEFAULT),
                        frozenset(resources))
            return Record(call,bytes.fromhex(result),failed,ref)
        self.history.extend(map(unpack,state['history']))
        for reason,count,row,relative in state['blocks']:
            record = unpack(row)
            self.blocked[record.call.key] = Block(reason,count,record,relative)
        if state['watching']:
            self.observing = 0
            self.stalls, self.rounds = state['stalls'], state['rounds']
