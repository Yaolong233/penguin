"""User memories shared across local CLI sessions of one workspace."""

from dataclasses import dataclass
from datetime import date, datetime, timedelta
import re
import time
from uuid import uuid4

from budget import estimate_tokens
import preferences
import consolidation
from storage import ensure_memory_schema, transaction
from memory_records import CATEGORIES, Entry, MAX_ITEMS, MAX_TOKENS, NOTE, SECRET, fingerprint, normalize, terms


COMMANDS = {
    '/remember',
    '/memory',
    '/update',
    '/forget',
    '/recall',
    '/candidates',
    '/dismiss',
    '/accept',
    '/relearn',
    '/consolidate',
    '/merge',
    '/sources',
}


def expiry(value):
    match = re.search(r'有效至\s*(\d{4}-\d\d-\d\d)[。.]?$', value)
    if not match:
        if re.search(r'有效至\s*\d', value):
            raise ValueError('有效期应为本地日期 YYYY-MM-DD')
        return None
    try:
        end = date.fromisoformat(match[1]) + timedelta(days=1)
        stamp = datetime.combine(end, datetime.min.time()).timestamp()
    except (ValueError, OverflowError, OSError) as exc:
        raise ValueError('有效期应为本地日期 YYYY-MM-DD') from exc
    if stamp <= time.time():
        raise ValueError('该日期已过期')
    return stamp


def parse(text):
    kind, sep, rest = text.partition(' ')
    if sep and kind in CATEGORIES:
        text = rest.strip()
    else:
        kind = '偏好' if re.match(r'^(以后|今后|我喜欢|我希望|我偏好|我习惯|请始终)', text) else '事实'
    topic, sep, value = text.partition('=')
    if not sep:
        topic, value = '', text
    if sep and not topic.strip():
        raise ValueError('请提供主题或直接输入内容')
    return kind, topic.strip(), value.strip()


# Small offline vocabulary. It only signals relevance, never infers a preference's polarity.
CONCEPTS = (
    ('简洁', '简短', '精简', '简明', '长话短说', '啰嗦', '冗长', '言简意赅'),
    (
        '回答方式',
        '表达方式',
        '平时喜欢',
        '平时的方式',
        '我的风格',
        '沟通风格',
        '回答详略',
        '冗长',
        '简洁回答',
        '简短回答',
        '详细回答',
        '先给结论',
    ),
    ('常住地', '居住地', '住在', '住哪', '定居', '生活在哪'),
    ('通勤', '上班路上', '上下班', '去公司', '去单位'),
    ('编程语言', '开发语言', '写代码', '写程序'),
    ('出行', '旅行', '旅游', '出差'),
    ('开会', '会议', '例会'),
    ('报错', '故障', '异常', '出错', '排错'),
    ('文档', '说明书', '使用手册'),
    ('备份', '留副本', '保留副本'),
)


def concepts_in(text):
    return {i for i, phrases in enumerate(CONCEPTS) if any(p in text for p in phrases)}


@dataclass(frozen=True)
class Hit:
    item: Entry
    score: float
    direct: bool
    reason: str


def preview(hits):
    return '\n'.join(f'{h.item.describe()} · 匹配依据「{h.reason}」' for h in hits) or '没有匹配的长期记忆。'


def payload(entries):
    return {'使用规则': NOTE, '条目': [e.payload() for e in entries]}


class MemoryStore:
    def __init__(self, db, scope, *, learning=True, encoder=None, initialize=True):
        if initialize:
            ensure_memory_schema(db)
        self.encoder = encoder
        self.learning = learning
        self.db, self.scope = db, scope

    def proposals(self, now):
        rows = self.db.execute(
            """SELECT id,kind,topic,value,session,created,NULL FROM memory_proposals
               WHERE scope=? AND created>?""",
            (self.scope, now - 30 * 86400),
        )
        return [Entry(*row) for row in rows]

    def sources(self, mid):
        rows = self.db.execute(
            """SELECT id,kind,topic,value,session,updated,NULL FROM memory_sources
                              WHERE scope=? AND owner=? ORDER BY updated DESC""",
            (self.scope, mid),
        )
        return '\n'.join(Entry(*r).describe() for r in rows) or '没有可查看的合并来源。'


    def merge(self, session, arg):
        raw, sep, value = arg.partition('=')
        ids = raw.split()
        db, scope = self.db, self.scope
        with transaction(db):
            self._prune()
            items = consolidation.resolve(self, ids)
            first = items[0]
            if not sep:
                if any(e.value != first.value for e in items):
                    raise ValueError('内容不同，请在 ID 列表后加 =最终内容')
                value = first.value
            value = value.strip()
            new = uuid4().hex[:10]
            for e in items:
                self._ignore(e.value)
                db.execute('DELETE FROM long_term_memory WHERE scope=? AND id=?', (scope, e.id))
                db.execute('DELETE FROM memory_learning WHERE scope=? AND id=?', (scope, e.id))
                db.execute('DELETE FROM memory_hits WHERE scope=? AND id=?', (scope, e.id))
                db.execute('UPDATE memory_sources SET owner=? WHERE scope=? AND owner=?', (new, scope, e.id))
                db.execute(
                    'INSERT INTO memory_sources VALUES(?,?,?,?,?,?,?,?)',
                    (scope, new, e.id, e.kind, e.topic, e.value, e.session, e.updated),
                )
            if first.kind == '偏好':
                for topic in preferences.covered(first.topic, value):
                    if self._existing(topic):
                        raise ValueError('还有同主题偏好，请先核对 /memory')
                    db.execute(
                        "DELETE FROM memory_learning WHERE scope=? AND topic=? AND state='pending'",
                        (scope, topic),
                    )
            self._write(session, first.kind, first.topic, value, new)
            if (
                db.execute(
                    'SELECT expires FROM long_term_memory WHERE scope=? AND id=?', (scope, new)
                ).fetchone()[0]
                != first.expires
            ):
                raise ValueError('合并时须保留原有效期')
            db.execute('DELETE FROM memory_proposals WHERE scope=? AND digest=?', (scope, fingerprint(value)))
        return '已合并，查看来源请用 /sources ' + new


    def _ignore(self, value):
        key = (self.scope, fingerprint(value))
        self.db.execute('INSERT OR IGNORE INTO memory_ignored VALUES(?,?)', key)
        self.db.execute('DELETE FROM memory_proposals WHERE scope=? AND digest=?', key)

    def unseen(self, lines):
        known = {fingerprint(e.value) for e in self.entries()}
        result = []
        cutoff = time.time() - 30 * 86400
        for line in lines:
            digest = fingerprint(line)
            if digest in known:
                continue
            known.add(digest)
            if not self.db.execute(
                """SELECT 1 FROM memory_ignored WHERE scope=? AND digest=?
                   UNION ALL SELECT 1 FROM memory_proposals WHERE scope=? AND digest=? AND created>?""",
                (self.scope, digest, self.scope, digest, cutoff),
            ).fetchone():
                result.append(line)
        return result

    def propose(self, session, items):
        if not self.learning or not items:
            return 0
        with transaction(self.db):
            self._prune()
            known = {fingerprint(e.value) for e in self.entries()}
            count = 0
            for kind, topic, value in items:
                digest = fingerprint(value)
                if digest in known or SECRET.search(normalize(topic + '=' + value)):
                    continue
                if self.db.execute(
                    'SELECT 1 FROM memory_ignored WHERE scope=? AND digest=?', (self.scope, digest)
                ).fetchone():
                    continue
                if kind == '偏好' and self._restricted(topic, value):
                    continue
                count += self.db.execute(
                    """INSERT INTO memory_proposals VALUES(?,?,?,?,?,?,?,?)
                    ON CONFLICT(scope,digest) DO NOTHING""",
                    (self.scope, 'm' + uuid4().hex[:10], kind, topic, value, session, time.time(), digest),
                ).rowcount
            self.db.execute(
                """DELETE FROM memory_proposals WHERE scope=? AND id IN (
                            SELECT id FROM memory_proposals WHERE scope=? ORDER BY created DESC,rowid DESC LIMIT -1 OFFSET 50)""",
                (self.scope, self.scope),
            )
            return count

    def _restricted(self, topic, value):
        for key in preferences.covered(topic, value):
            if (
                self._existing(key)
                or self.db.execute(
                    'SELECT 1 FROM memory_learning WHERE scope=? AND topic=?', (self.scope, key)
                ).fetchone()
            ):
                return True
        return False

    def _review_proposal(self, command, cid):
        row = self.db.execute(
            'SELECT kind,topic,value,session FROM memory_proposals WHERE scope=? AND id=?', (self.scope, cid)
        ).fetchone()
        if not row:
            raise ValueError('请用 /candidates 核对候选 ID')
        kind, topic, value, session = row
        if command == '/dismiss':
            self._ignore(value)
            return '已忽略该原句，之后不再提取相同内容。'
        if kind == '偏好' and self._restricted(topic, value):
            raise ValueError('已存在同主题偏好或学习限制，请核对 /memory 和 /candidates')
        result = self._write(session, kind, topic, value, uuid4().hex[:10])
        self.db.execute('DELETE FROM memory_proposals WHERE scope=? AND id=?', (self.scope, cid))
        return result

    def entries(self):
        rows = self.db.execute(
            """SELECT m.id,m.kind,m.topic,m.value,m.session,m.updated,m.expires,
                EXISTS(SELECT 1 FROM memory_learning l WHERE l.scope=m.scope AND l.id=m.id AND l.state='learned'),
                (SELECT h.last_hit FROM memory_hits h WHERE h.scope=m.scope AND h.id=m.id)
                FROM long_term_memory m
            WHERE scope=? ORDER BY updated DESC,rowid DESC""",
            (self.scope,),
        )
        return [Entry(*row) for row in rows]

    def write(self, session, kind, topic, value, replace_id=None):
        with transaction(self.db):
            if replace_id:
                self._prune()
                old_value = self.db.execute(
                    'SELECT value FROM long_term_memory WHERE scope=? AND id=?', (self.scope, replace_id)
                ).fetchone()
                if old_value and old_value[0] != value:
                    self._ignore(old_value[0])
            keys = preferences.covered(topic, value) if kind == '偏好' else set()
            if keys:
                self._prune()
                for old in self.entries():
                    if old.learned and old.topic in keys and old.id != replace_id:
                        if not replace_id and (
                            old.value == value or preferences.extract(value) == (old.topic, old.value)
                        ):
                            return '已记住，无需重复保存 · ' + old.id
                        raise ValueError(
                            f'已有自动学习的偏好，原记录未变。请核对 /memory，再用 /update {old.id} 新内容'
                        )
            new_id = uuid4().hex[:10]
            result = self._write(session, kind, topic, value, new_id, replace_id)
            if replace_id:
                self.db.execute(
                    'UPDATE memory_sources SET owner=? WHERE scope=? AND owner=?',
                    (new_id, self.scope, replace_id),
                )
                self.db.execute('DELETE FROM memory_hits WHERE scope=? AND id=?', (self.scope, replace_id))
            self.db.execute(
                'DELETE FROM memory_proposals WHERE scope=? AND digest=?', (self.scope, fingerprint(value))
            )
            for key in keys:
                self.db.execute(
                    "DELETE FROM memory_learning WHERE scope=? AND topic=? AND state='pending'",
                    (self.scope, key),
                )
            if replace_id:
                self.db.execute(
                    'DELETE FROM memory_learning WHERE scope=? AND id=?', (self.scope, replace_id)
                )
            return result

    def _write(self, session, kind, topic, value, new_id, replace_id=None):
        if not normalize(value) or len(value) > 500 or len(topic) > 64 or not (topic + value).isprintable():
            raise ValueError('内容需要 1–500 个可显示字符，主题最多 64 个字符')
        if SECRET.search(normalize(topic + '=' + value)):
            raise ValueError('检测到疑似凭据，未写入长期记忆')
        until = expiry(value)
        key = 'topic:' + normalize(topic) if topic else 'free:' + normalize(value)
        value_key = normalize(value)
        if replace_id:
            # The ID identifies the exact version the user saw. Roll back on conflict.
            changed = self.db.execute(
                'DELETE FROM long_term_memory WHERE scope=? AND id=?', (self.scope, replace_id)
            )
            if not changed.rowcount:
                raise ValueError('该记忆已变化，请重新查看 /memory')
        row = self.db.execute(
            """INSERT INTO long_term_memory VALUES(?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT DO NOTHING""",
            (self.scope, new_id, kind, topic, value, session, time.time(), until, key, value_key),
        )
        if not row.rowcount:
            conflict = self.db.execute(
                """SELECT id,value_key FROM long_term_memory
                WHERE scope=? AND kind=? AND topic_key=?""",
                (self.scope, kind, key),
            ).fetchone()
            if not replace_id and conflict and conflict[1] == value_key:
                return '已记住，无需重复保存 · ' + conflict[0]
            if conflict:
                raise ValueError(f'存在冲突，原记录未变。请核对 /memory，再用 /update {conflict[0]} 新内容')
            raise ValueError('未能保存记忆，请重试')
        return ('已更新长期记忆 · ' if replace_id else '已记住 · ') + new_id

    def _prune(self):
        # Acquire SQLite's write lock before checking for a concurrent promotion or dismissal.
        self.db.execute(
            "DELETE FROM memory_learning WHERE scope=? AND state='pending' AND seen<=?",
            (self.scope, time.time() - 30 * 86400),
        )

        self.db.execute(
            'DELETE FROM memory_proposals WHERE scope=? AND created<=?',
            (self.scope, time.time() - 30 * 86400),
        )

    def _block(self, topic):
        self.db.execute(
            """INSERT INTO memory_learning(scope,topic,state)
                           VALUES(?,?,'blocked') ON CONFLICT(scope,topic) DO UPDATE SET
                           state='blocked',id=NULL,value=NULL,session=NULL,seen=NULL""",
            (self.scope, topic),
        )

    def _existing(self, topic):
        return next(
            (
                e
                for e in self.entries()
                if e.kind == '偏好' and topic in preferences.covered(e.topic, e.value)
            ),
            None,
        )

    def _promote(self, session, topic, value, automatic):
        mid = uuid4().hex[:10]
        self._write(session, '偏好', topic, value, mid)
        if automatic:
            self.db.execute(
                """UPDATE memory_learning SET state='learned',id=?,value=NULL,session=NULL,seen=NULL
                            WHERE scope=? AND topic=?""",
                (mid, self.scope, topic),
            )
        else:
            self.db.execute('DELETE FROM memory_learning WHERE scope=? AND topic=?', (self.scope, topic))
        label = '已自动记住' if automatic else '已确认偏好'
        return f'{label} · {topic} = {value} · /forget {mid}'

    def observe(self, session, text):
        pair = preferences.extract(text) if self.learning else None
        if not pair:
            return
        topic, value = pair
        with transaction(self.db):
            self._prune()
            row = self.db.execute(
                'SELECT state,value FROM memory_learning WHERE scope=? AND topic=?', (self.scope, topic)
            ).fetchone()
            if row and row[0] == 'blocked':
                return
            old = self._existing(topic)
            if old:
                if old.value != value and preferences.extract(old.value) != pair:
                    return f'{topic}已有记录，未自动修改。请核对 /memory {old.id}，需要时用 /update {old.id} 新内容'
                return
            if row == ('pending', value):
                return self._promote(session, topic, value, True)
            cid = uuid4().hex[:10]
            self.db.execute(
                """INSERT INTO memory_learning VALUES(?,?,'pending',?,?,?,?)
                ON CONFLICT(scope,topic) DO UPDATE SET id=excluded.id,value=excluded.value,
                session=excluded.session,seen=excluded.seen,state='pending'""",
                (self.scope, topic, cid, value, session, time.time()),
            )
            return f'候选偏好 · {topic} = {value} · 再次表达后自动保存，也可 /accept {cid} 或 /dismiss {cid}'

    def _review(self, session, command, arg):
        with transaction(self.db):
            self._prune()
            if command == '/candidates':
                rows = self.db.execute(
                    """SELECT topic,state,id,value,session FROM memory_learning
                                  WHERE scope=? AND state!='learned' ORDER BY topic""",
                    (self.scope,),
                )
                lines = [
                    f'{topic} · 已停学 · /relearn {topic}'
                    if state == 'blocked'
                    else f'{cid} · {topic} = {value} · {source}'
                    for topic, state, cid, value, source in rows
                ]
                proposals = self.db.execute(
                    """SELECT id,kind,topic,value,session FROM memory_proposals
                                        WHERE scope=? ORDER BY created DESC,rowid DESC""",
                    (self.scope,),
                )
                lines.extend(
                    f'{cid} · 模型候选 · {kind} · {topic} · 原话「{value}」 · {source}'
                    for cid, kind, topic, value, source in proposals
                )
                return '\n'.join(lines) or '暂无候选记忆。'
            if command in ('/accept', '/dismiss') and arg.startswith('m'):
                return self._review_proposal(command, arg)
            if command == '/relearn':
                if not self.db.execute(
                    "DELETE FROM memory_learning WHERE scope=? AND topic=? AND state='blocked'",
                    (self.scope, arg),
                ).rowcount:
                    raise ValueError('请用 /candidates 核对已停学的主题')
                return f'已允许重新学习 · {arg}'
            row = self.db.execute(
                "SELECT topic,value FROM memory_learning WHERE scope=? AND id=? AND state='pending'",
                (self.scope, arg),
            ).fetchone()
            if not row:
                raise ValueError('请用 /candidates 核对候选 ID')
            topic, value = row
            if command == '/dismiss':
                self._block(topic)
                return f'已忽略并停止学习 · {topic}'
            if self._existing(topic):
                raise ValueError('已有偏好，请用 /memory 核对')
            return self._promote(session, topic, value, False)

    def command(self, session, command, arg):
        arg = arg.strip()
        if command in ('/consolidate', '/merge', '/sources'):
            if command == '/merge':
                return self.merge(session, arg)
            if command == '/sources':
                return self.sources(arg)
            return consolidation.report(self, arg)
        if command in ('/candidates', '/accept', '/dismiss', '/relearn'):
            return self._review(session, command, arg)
        if command == '/remember':
            return self.write(session, *parse(arg))
        if command == '/forget':
            with transaction(self.db):
                self._prune()
                item = next((e for e in self.entries() if e.id == arg), None)
                if not item:
                    raise ValueError('请用 /memory 核对本工作区的记忆 ID')
                self.db.execute('DELETE FROM long_term_memory WHERE scope=? AND id=?', (self.scope, arg))
                self.db.execute('DELETE FROM memory_sources WHERE scope=? AND owner=?', (self.scope, arg))
                self.db.execute('DELETE FROM memory_hits WHERE scope=? AND id=?', (self.scope, arg))
                self._ignore(item.value)
                if item.kind == '偏好':
                    for topic in preferences.covered(item.topic, item.value):
                        self._block(topic)
            note = (
                '对应主题已暂停学习，可用 /candidates 查看。'
                if item.kind == '偏好' and preferences.covered(item.topic, item.value)
                else ''
            )
            return '已从长期记忆删除。历史问答及已发送的内容不受影响。' + note
        if command == '/update':
            target, _, value = arg.partition(' ')
            item = next((e for e in self.entries() if e.id == target), None)
            if not item:
                raise ValueError('请用 /memory 核对本工作区的记忆 ID')
            return self.write(session, item.kind, item.topic, value.strip(), target)
        if command == '/memory':
            items = [
                e
                for e in self.entries()
                if normalize(arg) in normalize(f'{e.id} {e.kind} {e.topic} {e.value}')
            ]
        elif command == '/recall':
            return preview(self.rank(self.active(), arg, MAX_TOKENS, {}))
        else:
            raise ValueError('未知记忆命令')
        return '\n'.join(e.describe() for e in items) or '没有匹配的长期记忆。'

    def record_hits(self, items):
        if not items or not self.learning:
            return
        with transaction(self.db):
            self.db.executemany(
                """INSERT OR REPLACE INTO memory_hits
                SELECT scope,id,? FROM long_term_memory WHERE scope=? AND id=?
                AND (expires IS NULL OR expires>?)""",
                [(time.time(), self.scope, e.id, time.time()) for e in items],
            )

    def active(self):
        now = time.time()
        return [e for e in self.entries() if not e.expires or e.expires > now]

    async def search(self, question, limit, trace, timeout=3):  # noqa: ASYNC109 - Public search API bounds optional embedding lookup.
        if limit <= 0:
            return []
        items = self.active()
        similarities = {}
        if self.encoder and items and question.strip():
            similarities = await self.encoder.scores(self, question, items, timeout, trace)
            # Re-read after yielding control. Never use stale versions or add new ones mid-turn.
            original = {e.id for e in items}
            items = [e for e in self.active() if e.id in original]
        return self.rank(items, question, limit, similarities)

    def select(self, question, limit):
        return [hit.item for hit in self.rank(self.active(), question, limit, {})]

    def rank(self, items, question, limit, similarities):
        if limit <= 0:
            return []
        query = normalize(question)[:4096]
        tokens = terms(query)
        concepts = concepts_in(query)
        progress = bool(re.search('进度|进展|继续|做到哪|下一步', query))
        ranked = []
        now = time.time()
        for item in items:
            topic = normalize(item.topic)
            score = 0
            reasons = []
            if topic and topic in query:
                # Even after 25% aging, an exact topic outranks a non-topic match (at most 20).
                score += 28
                reasons.append('主题')
            common = tokens & terms(topic)
            body = tokens & terms(item.value)
            if common or body:
                score += min(7, 3 * len(common) + len(body))
                reasons.append('关键词')
            related = concepts & concepts_in(normalize(item.topic + ' ' + item.value))
            if related:
                score += min(5, 3 * len(related))
                reasons.append('相关表达')
            similarity = similarities.get(item.id)
            if similarity is not None:
                score += 6 * similarity
                reasons.append(f'向量 {similarity:.2f}')
            direct = bool(reasons)
            if item.kind == '项目' and progress:
                score += 2
                reasons.append('项目进度')
            if not score:
                if item.kind != '偏好':
                    continue
                reasons.append('默认偏好')
            age = max(0, now - (item.last_hit or item.updated))
            weight = 1 - min(0.25, age // (90 * 86400) * 0.1)
            ranked.append(Hit(item, score * weight, direct, '、'.join(reasons)))
        ranked.sort(key=lambda h: (h.score, h.item.last_hit or h.item.updated), reverse=True)
        selected = []
        defaults = 0
        for hit in ranked:
            if not hit.score and defaults >= 3:
                continue
            if estimate_tokens(payload([h.item for h in selected] + [hit.item])) > limit:
                continue
            selected.append(hit)
            defaults += int(not hit.score)
            if len(selected) >= MAX_ITEMS:
                break
        return selected

    def current(self, items):
        if not items:
            return []
        ids = [e.id for e in items]
        rows = self.db.execute(
            f"""SELECT id FROM long_term_memory WHERE scope=? AND
            (expires IS NULL OR expires>?) AND id IN ({','.join('?' for _ in ids)})""",
            (self.scope, time.time(), *ids),
        )
        active = {row[0] for row in rows}
        return [e for e in items if e.id in active]


class MemoryView:
    """A turn may lose revoked items, but never picks up new data mid-run."""

    def __init__(self):
        self.store = None
        self.selected = []
        self.changed = False
        self.matched = set()

    async def attach(self, store, question, limit, trace, seconds):
        self.store = store
        hits = await store.search(question, min(MAX_TOKENS, limit), trace, seconds)
        self.selected = [h.item for h in hits]
        self.matched = {h.item.id for h in hits if h.direct}

    def record_hits(self):
        if self.store:
            self.store.record_hits([e for e in self.selected if e.id in self.matched])

    def refresh(self):
        if self.selected:
            active = self.store.current(self.selected)
            if len(active) != len(self.selected):
                self.changed = True
                self.selected = active
        return self.changed

    def data(self):
        return payload(self.selected)
