"""Local stop generation and per-request token reservations shared across processes."""

import argparse
import asyncio
import diagnostics
from contextlib import closing
from contextvars import ContextVar
from datetime import datetime
import json
import math
import time
from uuid import uuid4
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from budget import TokenUsage, estimate_tokens
from storage import open_database, transaction

# Inherited by read-only branches and deferred extraction even after CURRENT_RUN is cleared.
ROOT = ContextVar('governance_root', default=None)


def policy(db):
    row = db.execute('SELECT stopped,epoch,daily,zone FROM governance WHERE id=1').fetchone()
    if not row:
        raise ValueError('本机治理配置缺失，操作已停止')
    return row


def require_active(db, epoch=None):
    stopped, current, *_ = policy(db)
    if stopped or (epoch is not None and current != epoch):
        raise ValueError('本机已紧急停止或任务授权已失效，请核对后重新启动任务')
    return current


def day(zone):
    return datetime.now(ZoneInfo(zone) if zone else None).date().isoformat()


def usage(db, date):
    return db.execute(
        """SELECT count(*),
        coalesce(sum(CASE WHEN state='MEASURED' THEN tokens ELSE 0 END),0),
        coalesce(sum(CASE WHEN state='ESTIMATED' THEN tokens ELSE 0 END),0),
        coalesce(sum(CASE WHEN state='HELD' THEN tokens ELSE 0 END),0)
        FROM budget_holds WHERE day=?""",
        (date,),
    ).fetchone()


def admin(path, args):
    parser = argparse.ArgumentParser(prog='penguin --governance')
    parser.add_argument('action', choices=['status', 'stop', 'resume', 'limit'])
    parser.add_argument('tokens', nargs='?', type=int)
    parser.add_argument('--zone')
    opt = parser.parse_args(args)
    if opt.action == 'limit':
        if opt.tokens is None or not 0 <= opt.tokens <= 10**15:
            parser.error('请指定每日 Token 上限，0 表示不限')
        if opt.zone is not None:
            try:
                ZoneInfo(opt.zone)
            except (ValueError, ZoneInfoNotFoundError):
                parser.error('无效时区')
    elif opt.tokens is not None or opt.zone is not None:
        parser.error('仅 limit 接受额度和时区')
    with closing(open_database(path)) as db, transaction(db, immediate=True):
        if opt.action == 'limit':
            db.execute('UPDATE governance SET daily=?,zone=coalesce(?,zone)', (opt.tokens, opt.zone))
        elif opt.action in ('stop', 'resume'):
            target = int(opt.action == 'stop')
            db.execute('UPDATE governance SET stopped=?,epoch=epoch+1 WHERE stopped!=?', (target, target))
        stopped, _, limit, zone = policy(db)
        date = day(zone)
        count, measured, estimated, held = usage(db, date)
        print(
            f'{"紧急停止" if stopped else "正常"} · {date} {zone or "本机时区"} · 每日上限 {limit or "不限"} Token'
        )
        print(f'{count} 次请求 · 实测 {measured} · 估算 {estimated} · 在途或未知预留 {held}')


def sync_run(db, run):
    # The same ledger covers foreground, parallel branches and deferred extraction.
    # Older runs without linked requests retain their original counters.
    if not run:
        return
    calls, tokens = db.execute('SELECT count(*),sum(tokens) FROM budget_holds WHERE run_id=?',
                               (run,)).fetchone()
    if calls:
        db.execute('UPDATE runs SET tokens=?,calls=? WHERE id=?', (tokens, calls, run))


def reconcile_budget(run):
    """Rebuild an incomplete live budget from this attempt only, including unsettled requests."""
    if not run or not run.budget or not run.budget.usage.incomplete:
        return
    rows = run.db.execute("""SELECT r.id,r.status,r.limits_json,coalesce(sum(h.tokens),0)
        FROM runs r LEFT JOIN budget_holds h ON h.run_id=? AND h.actor_run_id=r.id
        WHERE r.id=? OR r.parent_run_id=? GROUP BY r.id""", (run.id, run.id, run.id))
    # Running branches already occupy their entire slice. Replace it with ledger
    # charges only after completion, never add the two together.
    total = 0
    for actor, status, limits, tokens in rows:
        if actor != run.id and status == 'RUNNING':
            tokens = json.loads(limits).get('tokens') or 0
        total += tokens
    run.budget.usage.total = total


def reserve(db, purpose, amount, model=None):
    uid = uuid4().hex
    root, epoch = ROOT.get() or (uid, None)
    actor = diagnostics.RUN.get()
    with transaction(db, immediate=True):
        require_active(db, epoch)
        owner = None
        if actor:
            row = db.execute("""SELECT owner.id,owner.limits_json FROM runs r
                JOIN runs owner ON owner.id=coalesce(r.parent_run_id,r.id)
                WHERE r.id=? AND r.archived=0 AND owner.archived=0""", (actor,)).fetchone()
            if not row or row[0] != root:
                raise ValueError('模型请求与预算归属不一致')
            owner = root
            # limits_json is the remaining allowance at claim time, not the full chain ceiling.
            cap = json.loads(row[1] or '{}').get('tokens')
            if cap is not None:
                spent, = db.execute('SELECT coalesce(sum(tokens),0) FROM budget_holds WHERE run_id=?',
                                    (owner,)).fetchone()
                if spent + amount > cap:
                    raise ValueError('本次执行 Token 额度不足，未发送模型请求')
        _, _, limit, zone = policy(db)
        date = day(zone)
        if limit and sum(usage(db, date)[1:]) + amount > limit:
            raise ValueError('当日 Token 额度不足，未发送模型请求')
        db.execute(
            """INSERT INTO budget_holds(id,root,purpose,day,reserved,state,tokens,created,model_label,run_id,actor_run_id)
               VALUES(?,?,?,?,?,'HELD',?,?,?,?,?)""",
            (uid, root, purpose, date, amount, amount, time.time(), diagnostics.model_label(model),
             owner, actor),
        )
        sync_run(db, owner)
        diagnostics.model(db, uid, "HELD", amount)
    return uid


def settle(db, uid, choice, estimated, elapsed=None):
    cost = TokenUsage()
    cost.record(choice, estimated)
    with transaction(db):
        changed = db.execute(
            """UPDATE budget_holds SET state=?,tokens=?
            WHERE id=? AND state='HELD'""",
            ('ESTIMATED' if cost.estimated else 'MEASURED', cost.total, uid),
        ).rowcount
        if changed:
            owner, state = db.execute('SELECT run_id,state FROM budget_holds WHERE id=?', (uid,)).fetchone()
            sync_run(db, owner)
            # Late settlement may arrive after the child has closed its local budget.
            db.execute("""UPDATE runs SET tokens=(SELECT sum(tokens) FROM budget_holds
                    WHERE run_id=? AND actor_run_id=runs.id)
                WHERE id=(SELECT actor_run_id FROM budget_holds WHERE id=?)
                AND parent_run_id=? AND status!='RUNNING'""", (owner, uid, owner))
            diagnostics.model(db, uid, state, cost.total, elapsed)
        return changed


async def generate(loop, purpose, model, messages, *, tools, max_tokens, timeout, estimate=None):  # noqa: ASYNC109 - Forward the provider deadline unchanged.
    from functools import partial
    from loop import invoke
    from provider import chat, configuration

    if model is chat:
        configuration()
    elif isinstance(model, partial) and model.func is chat:
        configuration(model.keywords.get('model'))

    db = getattr(loop, 'database', None)
    if db is not None:
        if estimate is None:
            estimate = estimate_tokens(dict(messages=messages, tools=tools))
        uid = reserve(db, purpose, math.ceil(estimate * 1.1) + max_tokens, model)
    # Cancellation, transport errors and malformed replies leave the original hold intact.
    started = time.monotonic()
    try:
        choice = await invoke(model, messages, tools=tools, max_tokens=max_tokens, timeout=timeout)
    except (Exception, asyncio.CancelledError) as exc:
        if db is not None and diagnostics.RUN.get():
            state = 'CANCELLED' if isinstance(exc, asyncio.CancelledError) else (
                'TIMEOUT' if isinstance(exc, (TimeoutError, asyncio.TimeoutError)) else 'ERROR'
            )
            with transaction(db):
                diagnostics.model(db, uid, state, None,
                                  round((time.monotonic() - started) * 1000))
        raise
    if db is not None:
        settle(db, uid, choice, estimate, round((time.monotonic() - started) * 1000))
    return choice
