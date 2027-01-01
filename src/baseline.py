"""Small, hermetic harness checks. No user configuration, network or production database."""

import argparse
import asyncio
from contextlib import AsyncExitStack
import evaluation_report
import json
import re
from pathlib import Path
from tempfile import TemporaryDirectory
import time

from evaluation_cases import SUITE, COMPRESSION, ALIASES, Violation, response, check, run_case
from agent import CLI, MessageSource, SessionManager
from application import RuntimeConfig, build_agent
from budget import Limits
from gateway import Gateway, Incoming
from extensions import Extensions
from run_manager import Channel, RunManager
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
    if (case in SUITE or case in COMPRESSION) and case not in ALIASES.values():
        return await run_case(case, LIMITS, metrics)
    case = {'P05': 'plugin', 'C05': 'cancel'}.get(case, case)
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
            manager = RunManager(agent, lambda *_: None)
            stack.push_async_callback(manager.close)
            key = manager.key(CLI)
            manager.submit(key, QUESTION if case != 'plugin' else 'hello')
            run = manager.active[key]
            if case == 'cancel':
                await model.started.wait()
                manager.control(key, '/stop')
            await run.worker
        calls, tools, tokens, incomplete = db.execute(
            'SELECT calls,tools,tokens,incomplete FROM runs WHERE parent_run_id IS NULL'
        ).fetchone()
        branches = db.execute('SELECT state,report FROM delegations ORDER BY rowid').fetchall()
        status, body = db.execute('''SELECT r.status,r.answer FROM runs r
               WHERE r.parent_run_id IS NULL''').fetchone()
        metrics.update(
            model_calls=model.calls,
            recorded_calls=calls,
            tools=tools,
            synthetic_tokens=tokens,
            incomplete=bool(incomplete),
            branches=len(branches),
            run_status=status,
            task_status=status,  # historical report format
        )
        metrics['trace'] = [
            f'{k}.{s}' for k, s in db.execute('SELECT kind,state FROM run_events ORDER BY seq DESC LIMIT 16')
        ][::-1]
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
                    "SELECT args,result FROM operations WHERE name='read_file' AND state='SUCCEEDED'"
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


CATALOG = {**CASES, **SUITE, **COMPRESSION}
ALL = [k for k in CASES if k not in ALIASES] + list(SUITE)


async def evaluate(cases, repeat):
    rows = []
    for index in range(repeat):
        for case in cases if index % 2 == 0 else reversed(cases):
            row = dict(case=case, id=ALIASES.get(case, case), trial=index + 1)
            required = {
                'single': 2,
                'team': 2,
                'failure': 1,
                'D01': 1,
                'D02': 2,
                'D03': 1,
                'D04': 2,
                'D05': 1,
                'C02': 3,
                'C03': 2,
                'C04': 1,
            }
            if case in required:
                row.update(required=required[case], evidence=0)
            start = time.monotonic()
            try:
                await asyncio.wait_for(scenario(case, row), LIMITS.seconds)
            except asyncio.TimeoutError:
                row.update(outcome='system_failure', reason='timeout')
            except Violation as exc:
                row.update(
                    outcome='decision_error' if str(exc) == 'unsupported_answer' else 'system_failure',
                    reason=str(exc),
                )
            except NotImplementedError:
                row.update(outcome='uncovered', reason='capability_missing')
            except (ModuleNotFoundError, PermissionError) as exc:
                row.update(outcome='blocked', reason=type(exc).__name__)
            except Exception as exc:
                row.update(outcome='system_failure', reason=type(exc).__name__)
            else:
                row['outcome'] = 'passed'
            row['passed'] = row['outcome'] == 'passed'
            row['elapsed_ms'] = round((time.monotonic() - start) * 1000, 2)
            if row['passed']:
                row.pop('trace', None)
            rows.append(row)
    return evaluation_report.report(rows, LIMITS)


async def main(argv):
    parser = argparse.ArgumentParser(prog='penguin --eval', description='离线评测，默认每例三次')
    parser.add_argument(
        'case', nargs='?', choices=['all', 'suite', 'baseline', 'compression', *CATALOG], default='all'
    )
    parser.add_argument('--repeat', type=int, choices=range(1, 11))
    parser.add_argument('--json', action='store_true')
    parser.add_argument('--save', type=Path, help='在仓库外新建 JSON 报告')
    group = parser.add_mutually_exclusive_group()
    group.add_argument('--rerun-failed', type=Path, help='复跑报告中未通过的场景')
    group.add_argument('--compare', type=Path, help='按旧报告的场景与轮数对照')
    args = parser.parse_args(argv)
    repeat = args.repeat or 3
    cases = {'all': ALL, 'suite': list(SUITE), 'baseline': list(CASES), 'compression': list(COMPRESSION)}.get(
        args.case, [args.case]
    )
    if args.rerun_failed or args.compare:
        if args.case != 'all':
            parser.error('读取报告时由报告选择场景')
        try:
            previous = evaluation_report.load(args.rerun_failed or args.compare, CATALOG, LIMITS)
        except (OSError, ValueError, RecursionError) as exc:
            parser.error(f'报告不可用：{exc}')
        cases = [case for case, passed in previous.items() if args.compare or not all(passed)]
        if args.compare:
            counts = {len(v) for v in previous.values()}
            if len(counts) != 1 or args.repeat and args.repeat not in counts:
                parser.error('对照需要相同轮数')
            repeat = counts.pop()
    report = await evaluate(cases, repeat)
    if args.compare:
        report['comparison'] = evaluation_report.compare(previous, report)
    if args.save:
        try:
            evaluation_report.save(args.save, report)
        except (OSError, ValueError) as exc:
            parser.error(f'保存失败：{exc}')
    if args.json:
        print(json.dumps(report, ensure_ascii=False))
    else:
        print('🐧 离线评测 · 脚本模型 · 真实模型未验证')
        if not cases:
            print('没有需要复跑的场景')
        for case in cases:
            stats = report['by_case'][case]
            print(
                f'{case:8} {CATALOG[case]} · {stats["passed"]}/{stats["planned"]} · 中位 {stats["median_elapsed_ms"]:.2f} ms'
                f' · 模拟调用 {stats["model_calls"]} 次 · 工具 {stats["tools"]} 次'
            )
        for r in report['results']:
            if 'final_recall' in r:
                print(
                    f'{r["case"]} 第 {r["trial"]} 轮 · 首次召回 {r["initial_recall"]} · 最终召回 {r["final_recall"]} · 沿用旧信息 {r["stale_claims"]}'
                )
            if not r['passed']:
                print(f'{r["case"]} 第 {r["trial"]} 轮 · {r["outcome"]} · {r["reason"]}')
        print(
            f'通过 {report["passed"]}/{report["planned"]} 次 · 失败 {report["failed"]} · 受阻 {report["blocked"]} · 未覆盖 {report["uncovered"]}'
        )
        if args.compare:
            for key, title in [('regressed', '退步'), ('improved', '改善'), ('not_compared', '未比较')]:
                print(title + ' ' + ('、'.join(report['comparison'][key]) or '无'))
    return int(report['passed'] != report['planned'])
