"""Metadata, coverage and comparisons for the fixed offline experiments."""

from dataclasses import asdict
from hashlib import sha256
import json
from pathlib import Path
import re
from statistics import median
import subprocess

from evaluation_cases import ALIASES, GROUPS

VERSION = 'penguin-offline-1'
MODEL = 'script-1'
ADAPTER = 'simulated-1'
ROOT = Path(__file__).resolve().parents[1]
DOMAINS = {
    '感知': 'D01 D03 D05 P02',
    '记忆': 'M01 M02 M03 M04 M05',
    '推理': 'D02 D04 C01',
    '行动': 'T01 T02 T03 T04 T05',
    '反思': 'C03 T05 D05',
    '协作': 'C01 C02 C03 C04 C05',
    '治理': 'P01 P02 P03 P04 P05',
    '组合': 'F01 F02 F03 F04 F05',
}


def revision():
    try:
        value = subprocess.check_output(
            ['git', 'rev-parse', 'HEAD'], cwd=ROOT, stderr=subprocess.DEVNULL, timeout=2, text=True
        ).strip()
        return value if re.fullmatch('[a-f0-9]{40,64}', value) else None
    except (OSError, subprocess.SubprocessError):
        return None


def config(limits):
    return dict(suite=VERSION, model=MODEL, adapter=ADAPTER, limits=asdict(limits))


def summary(rows):
    n = len(rows)
    passed = sum(r['passed'] for r in rows)
    blocked = sum(r['outcome'] == 'blocked' for r in rows)
    missing = sum(r['outcome'] == 'uncovered' for r in rows)
    covered = n - blocked - missing
    required = sum(r.get('required', 0) for r in rows)
    evidence = sum(r.get('evidence', 0) for r in rows)
    return dict(
        planned=n,
        covered=covered,
        passed=passed,
        failed=covered - passed,
        blocked=blocked,
        uncovered=missing,
        completion=passed / n if n else None,
        pass_rate=passed / covered if covered else None,
        required=required,
        evidence=evidence,
        evidence_rate=evidence / required if required else None,
        median_elapsed_ms=median(r['elapsed_ms'] for r in rows) if n else None,
        model_calls=sum(r.get('model_calls', 0) for r in rows),
        tools=sum(r.get('tools', 0) for r in rows),
        successful_tokens=sum(r.get('synthetic_tokens', 0) for r in rows if r['passed']),
        failed_tokens=sum(r.get('synthetic_tokens', 0) for r in rows if not r['passed']),
        incomplete=sum(bool(r.get('incomplete', True)) for r in rows),
    )


def report(rows, limits):
    cfg = config(limits)
    groups = {
        label: summary([r for r in rows if r['id'].startswith(prefix)])
        for prefix, (label, _) in GROUPS.items()
    }
    domains = {name: summary([r for r in rows if r['id'] in ids.split()]) for name, ids in DOMAINS.items()}
    by_case = {
        k: summary([r for r in rows if r['case'] == k]) for k in dict.fromkeys(r['case'] for r in rows)
    }
    return dict(
        schema=2,
        mode='offline',
        real_model='unverified',
        commit=revision(),
        config_digest=sha256(json.dumps(cfg, sort_keys=True).encode()).hexdigest(),
        **cfg,
        results=rows,
        groups=groups,
        domains=domains,
        by_case=by_case,
        median_ms={k: v['median_elapsed_ms'] for k, v in by_case.items()},
        **summary(rows),
    )


def load(path, known, limits):
    if not path.is_file() or path.stat().st_size > 4_000_000:
        raise ValueError('需要 4 MB 内的本地离线报告')
    previous = json.loads(path.read_text(encoding='utf8'))
    if (
        not isinstance(previous, dict)
        or previous.get('mode') != 'offline'
        or previous.get('schema') != 2
        or any(previous.get(k) != v for k, v in config(limits).items())
    ):
        raise ValueError('报告版本、样例集或配置不同')
    rows = previous.get('results')
    if not isinstance(rows, list) or not rows:
        raise ValueError('缺少评测结果')
    results = {}
    for r in rows:
        if (
            not isinstance(r, dict)
            or not isinstance(r.get('case'), str)
            or r['case'] not in known
            or type(r.get('passed')) is not bool
        ):
            raise ValueError('无效场景或结果')
        case = ALIASES.get(r['case'], r['case'])
        if len(results.setdefault(case, [])) >= 10:
            raise ValueError('每例最多 10 轮')
        if r.get('trial') != len(results[case]) + 1:
            raise ValueError('场景轮次缺失或重复')
        results[case].append(r['passed'])
    return results


def compare(previous, current):
    changes = dict(regressed=[], improved=[], unchanged=[], not_compared=[])
    for case in previous.keys() | {r['id'] for r in current['results']}:
        old = previous.get(case, [])
        new = [r['passed'] for r in current['results'] if r['id'] == case]
        if not old or not new or len(old) != len(new):
            state = 'not_compared'
        else:
            diff = sum(new) - sum(old)
            state = 'improved' if diff > 0 else 'regressed' if diff < 0 else 'unchanged'
        changes[state].append(case)
    return {k: sorted(v) for k, v in changes.items()}


def save(path, data):
    if path.resolve().is_relative_to(ROOT):
        raise ValueError('请将评测报告保存在仓库外')
    with path.open('x', encoding='utf8') as out:
        json.dump(data, out, ensure_ascii=False, indent=2)
