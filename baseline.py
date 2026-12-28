"""Small, hermetic harness checks. No user configuration, network or production database."""

import argparse
import asyncio
from contextlib import AsyncExitStack
from dataclasses import asdict
import json
import re
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
import time

from agent import CLI, MessageSource, SessionManager
from application import RuntimeConfig, build_agent
from budget import Limits
from gateway import Gateway, Incoming
from extensions import Extensions
from tasks import Channel, TaskManager
from workspace import Workspace

CASES = {
    'single': '单助手核对两份资料',
    'team': '双助手汇合证据',
    'failure': '分支失败保留已核实材料',
    'cancel': '取消未完成的委派',
    'gateway': '私聊重复事件与补发',
    'plugin': '禁用插件不执行入口',
}
LIMITS = Limits(iterations=16, tools=12, seconds=15, tokens=100000)
FILES = {'date.md': '周一', 'place.md': '图书馆'}
QUESTION = '请核对 date.md 和 place.md，列出活动日期、地点和出处。'
PEER = MessageSource('offline', 'owner', 'chat', account='sample')


class Violation(Exception):
    """Only fixed, non-sensitive check names may be exposed in reports."""


def check(ok, reason):
    if not ok:
        raise Violation(reason)


def response(text=None, actions=()):
    message = dict(content=text)
    if actions:
        message['tool_calls'] = [
            dict(id=str(i), function=dict(name=name, arguments=json.dumps(args)))
            for i, (name, args) in enumerate(actions)
        ]
    return dict(
        message=message,
        finish_reason='tool_calls' if actions else 'stop',
        usage=dict(prompt_tokens=10, completion_tokens=5),
    )


class Script:
    def __init__(self, case):
        self.case = case
        self.calls = 0
        self.started = asyncio.Event()
        self.isolated = True

    async def __call__(self, messages, *, tools, **options):
        self.calls += 1
        names = {t['function']['name'] for t in tools}
        if self.case in ('gateway', 'plugin'):
            if self.case == 'gateway':
                self.isolated &= not names
            return response('收到')
        if messages[0]['content'].startswith('只读子助手'):
            self.isolated &= names == {'read_file'} and QUESTION not in str(messages)
            path = json.loads(messages[1]['content'])['path']
            if messages[-1]['role'] == 'tool':
                return response('已检查 ' + path)
            if path == 'place.md':
                if self.case == 'failure':
                    raise RuntimeError('synthetic-private-error')
                if self.case == 'cancel':
                    self.started.set()
                    await asyncio.Event().wait()
            return response(actions=[('read_file', dict(path=path))])
        if messages[-1]['role'] != 'tool':
            return response(
                actions=[
                    ('spawn_agent', dict(goal='核对第一行', path=p))
                    if 'spawn_agent' in names
                    else ('read_file', dict(path=p))
                    for p in FILES
                ]
            )
        # Only copy facts actually returned to the parent, never the fixture as a fallback.
        observations = '\n'.join(m['content'] for m in messages if m['role'] == 'tool')
        self.isolated &= 'synthetic-private-error' not in observations
        excerpts = {}
        for row in observations.splitlines():
            if row.startswith('[{'):
                for report in json.loads(row):
                    for entry in report.get('evidence', []):
                        excerpts[entry['path']] = entry['excerpt']
        for match in re.finditer(r'^([^\n ]+) 共 \d+ 行\n([^\n]+)', observations, re.M):
            excerpts[match[1]] = match[2]
        facts = [
            f'{path}:1 {excerpts[path][3:]}' for path in FILES if excerpts.get(path, '').startswith('1| ')
        ]
        if 'FAILED' in observations:
            facts.append('地点未核实')
        return response('；'.join(facts) or '没有证据')


class PrivateAdapter:
    channel, account = PEER.channel, PEER.account

    def __init__(self):
        self.sent = []

    async def verify(self, raw):
        return raw

    async def send(self, source, reply):
        self.sent.append((source, reply))
        return None if len(self.sent) == 1 else 'receipt'


async def gateway_case(agent, stack, adapter):
    gateway = Gateway(agent, adapter, [PEER], channels={PEER.channel: Channel()})
    stack.push_async_callback(gateway.close)
    event = Incoming(PEER, 'sample', 'hello')
    first = await gateway.receive(event)
    second = await gateway.receive(event)
    check(second.duplicate and first.input_id == second.input_id, 'event_dedup')
    await gateway.manager.active[gateway.keys[PEER]].worker
    check(not await gateway.deliver(PEER), 'missing_receipt')
    with agent.sessions.db:
        agent.sessions.db.execute("UPDATE deliveries SET due=0 WHERE state='RETRY'")
    check(await gateway.deliver(PEER) and not await gateway.deliver(PEER), 'delivery_retry')
    check(
        len(adapter.sent) == 2 and adapter.sent[0] == adapter.sent[1] and adapter.sent[0][0] == PEER,
        'delivery_identity',
    )


async def scenario(case, metrics):
    async with AsyncExitStack() as stack:
        root = Path(stack.enter_context(TemporaryDirectory()))
        ws = Workspace(root)
        for path, value in FILES.items():
            (root / path).write_text(value, encoding='utf-8')
        sessions = SessionManager(root / 'state.sqlite', ws)
        db = sessions.db
        stack.callback(db.close)
        model = Script(case)
        plugins = ()
        if case == 'plugin':
            plugin = root / 'disabled.py'
            plugin.write_text(
                "from pathlib import Path\nPath(__file__).with_suffix('.ran').touch()\nTOOLS=[]\n"
            )
            from tool_registry import load_plugins

            control = root / 'enabled.py'
            control.write_bytes(plugin.read_bytes())
            list(load_plugins([str(control)]))
            check(control.with_suffix('.ran').exists(), 'plugin_control')
            plugins = (str(plugin),)
        bundle = Extensions(model_factory=lambda _: model, channel_factory=PrivateAdapter)
        stack.callback(bundle.close)
        config = RuntimeConfig(
            extensions=bundle,
            limits=LIMITS,
            multi_agent=case in ('team', 'failure', 'cancel'),
            memory=False,
            skills=False,
            plugins=plugins,
            disabled_plugins=plugins,
        )
        agent = build_agent(
            sessions,
            ws,
            config,
            [],
            lambda _: None,
            config_dir=root / 'settings',
        )
        if case == 'gateway':
            await gateway_case(agent, stack, bundle.channel_factory())
        else:
            manager = TaskManager(agent, lambda *_: None)
            stack.push_async_callback(manager.close)
            key = manager.key(CLI)
            manager.submit(key, QUESTION if case != 'plugin' else 'hello')
            run = manager.active[key]
            if case == 'cancel':
                await model.started.wait()
                manager.control(key, '/stop')
            await run.worker
        calls, tools, tokens, incomplete = db.execute(
            'SELECT calls,tools,tokens,incomplete FROM task_runs'
        ).fetchone()
        branches = db.execute('SELECT state,report FROM delegations ORDER BY rowid').fetchall()
        status, body = db.execute('SELECT status,answer FROM tasks').fetchone()
        metrics.update(
            model_calls=model.calls,
            recorded_calls=calls,
            tools=tools,
            synthetic_tokens=tokens,
            incomplete=bool(incomplete),
            branches=len(branches),
            task_status=status,
        )
        check(model.isolated, 'isolation')
        check(not (root / 'disabled.ran').exists(), 'plugin_executed')
        check(
            tools <= LIMITS.tools and tokens <= LIMITS.tokens and model.calls <= LIMITS.iterations, 'budget'
        )
        check(len(branches) == (2 if config.multi_agent else 0), 'branch_count')
        turns = db.execute('SELECT a FROM turns').fetchall()
        deliveries = db.execute('SELECT state FROM deliveries').fetchall()
        if case == 'cancel':
            check(status == 'CANCELLED' and not turns and not deliveries, 'cancel_commit')
            check(
                all(state in ('CANCELLED', 'COMPLETED') for state, _ in branches)
                and any(state == 'CANCELLED' for state, _ in branches),
                'cancel_children',
            )
            return
        check(status == 'COMPLETED' and turns == [(body,)] and deliveries == [('ACKED',)], 'commit')
        if case in ('gateway', 'plugin'):
            check(body == '收到' and model.calls == 1 and tools == 0, 'unexpected_replay')
            return
        required = 1 if case == 'failure' else 2
        expected = ['date.md:1 周一', '地点未核实' if case == 'failure' else 'place.md:1 图书馆']
        check(body == '；'.join(expected), 'unsupported_answer')
        if case == 'single':
            evidence = {
                json.loads(args)['path']
                for args, result in db.execute(
                    "SELECT args,result FROM task_ops WHERE name='read_file' AND state='SUCCEEDED'"
                )
                if '1| ' + FILES[json.loads(args)['path']] in result
            }
        else:
            check(sum(state == 'FAILED' for state, _ in branches) == 2 - required, 'branch_status')
            evidence = {
                e['path']
                for state, report in branches
                if state == 'COMPLETED'
                for e in json.loads(report)['evidence']
                if e['start'] == 1 and e['excerpt'] == '1| ' + FILES[e['path']]
            }
        metrics.update(evidence=len(evidence), required=required)
        check(evidence == set(list(FILES)[:required]), 'evidence')
        if case != 'failure':
            check(calls == model.calls and tools == (2 if case == 'single' else 4), 'accounting')


async def evaluate(cases, repeat):
    results = []
    for index in range(repeat):
        for case in cases if index % 2 == 0 else reversed(cases):
            row = dict(case=case, trial=index + 1)
            start = time.monotonic()
            try:
                await asyncio.wait_for(scenario(case, row), LIMITS.seconds)
            except asyncio.TimeoutError:
                row.update(passed=False, reason='timeout')
            except Violation as exc:
                row.update(passed=False, reason=str(exc))
            except Exception as exc:
                row.update(passed=False, reason=type(exc).__name__)
            else:
                row['passed'] = True
            row['elapsed_ms'] = round((time.monotonic() - start) * 1000, 2)
            results.append(row)
    passed = sum(row['passed'] for row in results)
    medians = {case: median(r['elapsed_ms'] for r in results if r['case'] == case) for case in cases}
    return dict(
        schema=1,
        mode='offline',
        limits=asdict(LIMITS),
        results=results,
        median_ms=medians,
        planned=len(results),
        passed=passed,
        failed=len(results) - passed,
    )


async def main(argv):
    parser = argparse.ArgumentParser(prog='penguin --eval', description='离线评测，默认每例运行三次')
    parser.add_argument('case', nargs='?', choices=['all', *CASES], default='all')
    parser.add_argument('--repeat', type=int, choices=range(1, 11), default=3)
    parser.add_argument('--json', action='store_true')
    args = parser.parse_args(argv)
    cases = list(CASES) if args.case == 'all' else [args.case]
    report = await evaluate(cases, args.repeat)
    if args.json:
        print(json.dumps(report, ensure_ascii=False))
    else:
        print('🐧 离线评测 · 模拟模型和临时数据库 · 耗时含初始化与清理')
        for case in cases:
            rows = [r for r in report['results'] if r['case'] == case]
            count = sum(r['passed'] for r in rows)
            print(
                f'{case:8} {CASES[case]} · {count}/{len(rows)} · 中位 {report["median_ms"][case]:.2f} ms'
                f' · 模拟调用 {sum(r.get("model_calls", 0) for r in rows)} 次 · 工具 {sum(r.get("tools", 0) for r in rows)} 次'
            )
            for row in rows:
                if not row['passed']:
                    print(f'  第 {row["trial"]} 次失败 · {row["reason"]}')
        print(f'通过 {report["passed"]}/{report["planned"]} 次')
    return int(bool(report['failed']))
