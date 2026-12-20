"""Session-scoped evidence. Model proposals can only reference real user text."""
from dataclasses import dataclass, replace
from datetime import date, timedelta
import json
import re
import time

from budget import estimate_tokens


INSTRUCTIONS = """
另加字段 protection，数组，每项如 {"id":"12.1","priority":1,"related":[10],"action":"keep","target":null}。
user_parts 给出本批用户原话编号，前半是轮号，后半是片段号。只选本批编号，不生成原话。
priority 为 0 行动限制、1 决策纠正、2 目标要求、3 偏好、4 普通请求、5 简单确认。
优先保留独立约束和决定。依赖选项的回答继承决定优先级，related 列出必要的更早助手轮号。
明确替换用 replace，明确撤销用 revoke，冲突不明用 uncertain，target 指向同一事项的旧编号。
可引用本批更早片段或已有证据。提问、假设、临时例外不撤销旧要求。禁止推断授权。"""


def initialize(db):
    db.execute("""CREATE TABLE IF NOT EXISTS session_constraints(
        scope TEXT NOT NULL, name TEXT NOT NULL, source INTEGER NOT NULL,
        id TEXT NOT NULL, quote TEXT NOT NULL, priority INTEGER NOT NULL,
        related TEXT NOT NULL, status TEXT NOT NULL, changed_by TEXT, expires REAL,
        PRIMARY KEY(scope,name,id))""")


@dataclass(frozen=True)
class Item:
    source: int
    id: str
    quote: str
    priority: int
    related: tuple = ()
    status: str = 'active'
    changed_by: str | None = None
    expires: float | None = None

    def current(self):
        if self.status in ('active', 'uncertain') and self.expires and self.expires <= time.time():
            return replace(self, status='expired')
        return self


def records(db, scope, name, *, all_states=False):
    sql = """SELECT source,id,quote,priority,related,status,changed_by,expires
        FROM session_constraints JOIN sessions USING(scope,name)
        WHERE scope=? AND name=? AND source>after_turn"""
    if not all_states:
        sql += " AND status IN ('active','uncertain')"
    for source, key, quote, priority, related, status, change, expires in db.execute(
            sql + ' ORDER BY source,id', (scope, name)):
        item = Item(source, key, quote, priority, tuple(json.loads(related)), status, change, expires)
        yield item.current()


def allowance(window):
    return min(64000, max(8000, window // 20))


def expiry(text, created):
    # Interpret only explicit local calendar deadlines, never a model-supplied timestamp.
    match = re.search(r'(?:有效至|截至|截止到?)\s*(\d{4}-\d\d-\d\d)(?![\d :：点])', text)
    if match:
        try:
            day = date.fromisoformat(match[1])
        except ValueError:
            return None
    elif created and re.match(r'^(?:仅限今天|今天(?:不要|禁止|不许|不能|只))', text):
        day = date.fromtimestamp(created)
    else:
        return None
    try:
        return time.mktime((day + timedelta(days=1)).timetuple())
    except (ValueError, OverflowError, OSError):
        return None


CHOICE = re.compile(r'^(?:(?:算了|还是|就|刚刚|之前|你说|我|改为|改成|选择?|用|方案|第|那个|个|的|吧|[，, ])*)'
                    r'(?:[A-Za-z]|[一二三四五六七八九1-9])(?:个|方案)?吧?[。.!！]?$')
OPTIONS = re.compile(r'([AB12])[ .、:：)）]', re.I)
REVOKE = re.compile(r'撤销|取消|解除|收回')
CHANGE = re.compile(r'改成|改为|换成|替换|更正|改用|纠正')
DOUBT = re.compile(r'[?？]|不要取消|不撤销|不要撤销|不取消|不改|别改|不想|是否|如果|假如|考虑|能否|要不要|暂且|这次|本次|可不可以')


def classify(text):
    if re.search(r'禁止|不得|未经|不许|不允许|严禁|不要.{0,8}(?:删除|发送|修改|外发|提交|联网)', text):
        return 0
    if CHOICE.fullmatch(text) or CHANGE.search(text) or REVOKE.search(text) or re.search(
            r'决定|确定使用|采用|选用|使用|暂时不用', text):
        return 1
    if re.search(r'目标|务必|必须|要求', text):
        return 2
    if re.search(r'以后|偏好|尽量|我喜欢|我希望', text):
        return 3
    if re.fullmatch(r'(?:好的?|继续|同意|可以|就这个|没问题)[。！!]?', text):
        return 5
    return 4


def explicit_release(original, text):
    # Do not retire restrictions on an inferred topic match or an indirect request.
    rule = re.escape(original.rstrip('。；！'))
    return bool(re.fullmatch(r'(?:请)?(?:撤销|取消|解除)(?:之前的)?[「“"]?' + rule
                             + r'[」”"]?(?:这条限制)?[。！]?', text))


class Protection:
    def __init__(self, db, scope, name, window):
        self.db, self.scope, self.name = db, scope, name
        self.limit = allowance(window) if window else 8000
        self.old = {i.id: i for i in records(db, scope, name)}
        self.answers = {}

    def answer(self, source):
        if source not in self.answers:
            row = self.db.execute("""SELECT a FROM turns t JOIN sessions s
                ON t.root=s.scope AND t.name=s.name
                WHERE scope=? AND s.name=? AND t.rowid=? AND t.rowid>s.after_turn""",
                (self.scope, self.name, source)).fetchone()
            self.answers[source] = row[0] if row else None
        return self.answers[source]

    def links(self, source, text):
        choice = CHOICE.fullmatch(text)
        if not choice and classify(text) != 5:
            return ()
        rows = self.db.execute("""SELECT t.rowid FROM turns t JOIN sessions s
            ON t.root=s.scope AND t.name=s.name WHERE scope=? AND s.name=?
            AND t.rowid>s.after_turn AND t.rowid<? ORDER BY t.rowid DESC LIMIT 8""",
            (self.scope, self.name, source))
        for (seq,) in rows:
            if not choice:
                return (seq,)
            labels = {c.upper() for c in OPTIONS.findall(self.answer(seq))}
            if {'A', 'B'} <= labels or {'1', '2'} <= labels:
                return (seq,)
        return ()

    def parts(self, turns, history):
        items = {}
        for seq, start, _, _, created in turns:
            question = history[start]['content']
            for n, piece in enumerate(re.split(r'(?<=[。！？；])|\n+', question), 1):
                text = piece.strip()
                if not text:
                    continue
                key = f'{seq}.{n}'
                items[key] = Item(seq, key, text, classify(text), self.links(seq, text),
                                  expires=expiry(text, created))
        return items

    def apply(self, parts, proposals, evidence=()):
        # Each proposal is optional. Bad references never suppress local fallback.
        items = {key: i.current() for key, i in self.old.items()}
        visible = {row['id'] for row in evidence}
        by_id = {}
        if isinstance(proposals, list):
            for p in proposals:
                if isinstance(p, dict) and isinstance(p.get('id'), str) and p['id'] in parts:
                    by_id.setdefault(p['id'], p)
        for key, part in parts.items():
            p = by_id.get(key, {})
            priority = p.get('priority')
            refs = p.get('related', [])
            if (type(priority) is not int or not 0 <= priority <= 5 or not isinstance(refs, list)
                    or len(refs) > 8 or any(type(r) is not int or not 0 < r < part.source
                                           or self.answer(r) is None for r in refs)):
                p = {}
            if not p and part.priority == 4 and not part.expires:
                continue
            item = replace(part, priority=min(part.priority, priority) if p else part.priority,
                           related=tuple(dict.fromkeys(part.related + tuple(refs))) if p else part.related)
            if CHOICE.fullmatch(item.quote) and not item.related:
                continue
            action = p.get('action', 'keep')
            target = p.get('target')
            prior = items.get(target) if isinstance(target, str) else None
            if prior and target in self.old and target not in visible:
                prior = None
            if action == 'keep' and DOUBT.search(item.quote) and item.priority <= 1:
                item = replace(item, status='uncertain')
            if action != 'keep':
                if (not prior or prior.current().status not in ('active', 'uncertain')
                        or action not in ('replace', 'revoke', 'uncertain')):
                    item = replace(item, status='uncertain')
                else:
                    explicit = (action == 'replace' and CHANGE.search(item.quote)
                                or action == 'revoke' and REVOKE.search(item.quote))
                    if (not explicit or DOUBT.search(item.quote) or item.expires
                            or (prior.priority == 0 and not explicit_release(prior.quote, item.quote))):
                        item = replace(item, status='uncertain')
                    else:
                        status = 'revoked' if action == 'revoke' else 'superseded'
                        items[target] = replace(prior, status=status, changed_by=key)
                        if action == 'revoke':
                            item = replace(item, status='revoked')
            items[key] = item.current()
        return items

    @staticmethod
    def filter_summary(summary, items):
        # Also retire literal copies from the free-form model fields. Paraphrases
        # cannot be detected reliably, so the source evidence takes precedence.
        retired = {i.quote.rstrip('。！') for i in items.values()
                   if i.current().status in ('expired', 'superseded', 'revoked')}
        retired -= {i.quote.rstrip('。！') for i in items.values()
                    if i.current().status in ('active', 'uncertain')}
        if retired and summary:
            for field in ('constraints', 'decisions'):
                summary[field] = [s for s in summary[field] if s.strip().rstrip('。！') not in retired]

    def save(self, items):
        self.db.executemany("""INSERT INTO session_constraints VALUES(?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(scope,name,id) DO UPDATE SET status=excluded.status,
            changed_by=excluded.changed_by""", (
            (self.scope, self.name, i.source, i.id, i.quote, i.priority, json.dumps(i.related),
             i.status, i.changed_by, i.expires) for i in items.values() if self.old.get(i.id) != i))

    def select(self, items, last, turns, history, available):
        # Include the archived side of a choice even when the reply is still in the live tail.
        candidates = list(items.values())
        tail = [t for t in turns if t[0] > last][:8]
        for seq, start, _, _, _ in tail:
            text = history[start]['content'].strip()
            links = self.links(seq, text)
            if links and links[0] <= last:
                candidates.append(Item(seq, f'{seq}.tail', text, classify(text), links))
        remaining = min(self.limit, available) - 2
        selected, included = [], set()
        for item in sorted(candidates, key=lambda i: (i.priority, -i.source)):
            if item.current().status not in ('active', 'uncertain'):
                continue
            refs = {r: self.answer(r) for r in item.related if r not in included}
            if None in refs.values():
                continue
            entry = dict(id=item.id, priority=item.priority, status=item.status, user=item.quote)
            if item.related:
                entry['related'] = item.related
            if refs:
                entry['assistant'] = refs
            # Evidence is JSON inside the user message, hence the second encoding.
            cost = estimate_tokens(json.dumps(entry, ensure_ascii=False)) + 1
            if cost <= remaining:
                selected.append(entry)
                included.update(refs)
                remaining -= cost
        return selected
