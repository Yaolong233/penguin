"""Opt-in workspace goals. No imports or callbacks from the execution core."""

from contextlib import contextmanager
import time
from uuid import uuid4

from agent import CLI
from run_store import root_timeline, timeline_history
from storage import transaction


HELP = """工作区任务 · 仅手动创建和验收
/task new 目标
/task split 父ID 子目标
/task depend ID 前置ID    /task undepend ID 前置ID
/task list    /task show ID    /task archive
/task run ID [本次要求]    /task bg ID [本次要求]
/task link ID 当前会话的RunID    /task note ID 进展
/task done ID 成果摘要"""
BUSY = {'RUNNING', 'PAUSING', 'CANCELLING', 'PAUSED', 'INTERRUPTED', 'WAITING_USER', 'PENDING'}


def install(db):
    # No persistent triggers on core tables. A disabled extension cannot intercept a Run.
    db.execute("""CREATE TABLE IF NOT EXISTS local_task_goals(
        id TEXT PRIMARY KEY, scope TEXT NOT NULL, title TEXT NOT NULL,
        created REAL NOT NULL, result TEXT, completed REAL)""")
    db.execute('CREATE INDEX IF NOT EXISTS local_tasks_scope ON local_task_goals(scope,completed)')
    db.execute("""CREATE TABLE IF NOT EXISTS local_task_edges(
        goal TEXT NOT NULL, prerequisite TEXT NOT NULL, kind TEXT NOT NULL,
        PRIMARY KEY(goal,prerequisite), CHECK(goal!=prerequisite))""")
    db.execute("""CREATE TABLE IF NOT EXISTS local_task_links(
        timeline TEXT PRIMARY KEY, goal TEXT NOT NULL, linked_run TEXT NOT NULL)""")
    db.execute('CREATE INDEX IF NOT EXISTS local_task_by_goal ON local_task_links(goal)')
    db.execute("""CREATE TABLE IF NOT EXISTS local_task_notes(
        goal TEXT NOT NULL, created REAL NOT NULL, body TEXT NOT NULL)""")


def content(text):
    if not text or len(text) > 2000 or not text.isprintable():
        raise ValueError('请提供 1 至 2000 个可打印字符')
    return text


class Board:
    def __init__(self, manager, key):
        if manager.remote or key[0] != CLI:
            raise PermissionError('任务插件仅用于本地终端')
        self.manager, self.key, self.db = manager, key, manager.db
        self.scope, self.session = manager.owner(key)

    def goal(self, uid, *, editable=False):
        row = self.db.execute('SELECT title,result FROM local_task_goals WHERE scope=? AND id=?',
                              (self.scope, uid)).fetchone()
        if not row:
            raise ValueError('当前工作区没有该任务')
        if editable and row[1] is not None:
            raise ValueError('该任务已验收归档')
        return row

    def dependencies(self, uid):
        return self.db.execute("""SELECT g.id,g.title,g.completed,e.kind FROM local_task_edges e
            JOIN local_task_goals g ON g.id=e.prerequisite WHERE e.goal=? AND g.scope=?
            ORDER BY e.rowid""", (uid, self.scope)).fetchall()

    def attempts(self, uid):
        linked = self.db.execute('SELECT timeline FROM local_task_links WHERE goal=?', (uid,))
        runs = [r for (timeline,) in linked for r in timeline_history(self.db, self.scope, timeline)]
        return sorted(runs, key=lambda r: r.sequence)

    @staticmethod
    def active(attempts):
        return next((r for r in attempts if r.latest and r.status in BUSY), None)

    def check(self, uid, *, ready=True):
        title, _ = self.goal(uid, editable=True)
        busy = self.active(self.attempts(uid))
        if busy:
            raise ValueError(f'请先处理未结束的执行 {busy.id}')
        if ready:
            missing = [i for i, _, ended, _ in self.dependencies(uid) if ended is None]
            if missing:
                raise ValueError('请先验收前置任务：' + '、'.join(missing))
        return title

    def create(self, title, parent=None):
        if parent:
            self.check(parent, ready=False)
        uid = uuid4().hex[:12]
        self.db.execute('INSERT INTO local_task_goals(id,scope,title,created) VALUES(?,?,?,?)',
                        (uid, self.scope, content(title), time.time()))
        if parent:
            self.db.execute("INSERT INTO local_task_edges VALUES(?,?,'子任务')", (parent, uid))
        return '已创建 ' + uid

    def edge(self, uid, other, remove):
        self.check(uid, ready=False)
        self.goal(other)
        if remove:
            if not self.db.execute('DELETE FROM local_task_edges WHERE goal=? AND prerequisite=?',
                                   (uid, other)).rowcount:
                raise ValueError('未找到该依赖')
            return '已解除依赖，保留原任务'
        if self.db.execute("""WITH RECURSIVE deps(id) AS (
            SELECT ? UNION SELECT prerequisite FROM local_task_edges e JOIN deps d ON d.id=e.goal
        ) SELECT 1 FROM deps WHERE id=?""", (other, uid)).fetchone():
            raise ValueError('不能创建循环依赖')
        self.db.execute("INSERT OR IGNORE INTO local_task_edges VALUES(?,?,'前置')", (uid, other))
        return '已设置依赖'

    def link(self, uid, run_id):
        timeline = root_timeline(self.db, (self.scope, self.session), run_id)
        existing = self.db.execute('SELECT goal FROM local_task_links WHERE timeline=?', (timeline,)).fetchone()
        if existing:
            if existing[0] != uid:
                raise ValueError('这条执行链已经关联其他任务')
            return '已关联 ' + run_id
        self.check(uid)
        self.db.execute('INSERT INTO local_task_links VALUES(?,?,?)', (timeline, uid, run_id))
        return '已关联 ' + run_id

    @staticmethod
    def headline(uid, title, result, done, total, status):
        if result is not None:
            state = '已归档'
        elif done < total:
            state = '等待前置'
        elif status == 'COMPLETED':
            state = '待验收'
        else:
            state = status or '可开始'
        progress = f' · 前置 {done}/{total}' if total else ''
        return f'{uid} · {state}{progress} · {title}'

    def listing(self, archived):
        # Resolve only current heads, in execution order. Load history only for /task show.
        states = {}
        for uid, status in self.db.execute("""SELECT l.goal,h.status FROM local_task_links l
                JOIN local_task_goals g ON g.id=l.goal JOIN run_heads_view h ON h.id=l.timeline
                WHERE g.scope=? AND h.scope=g.scope AND (g.completed IS NOT NULL)=?
                ORDER BY h.rowid""", (self.scope, archived)):
            if states.get(uid) not in BUSY:
                states[uid] = status
        lines = []
        for uid, title, result, done, total in self.db.execute("""SELECT g.id,g.title,g.result,
                count(p.completed),count(p.id) FROM local_task_goals g
                LEFT JOIN local_task_edges e ON e.goal=g.id
                LEFT JOIN local_task_goals p ON p.id=e.prerequisite AND p.scope=g.scope
                WHERE g.scope=? AND (g.completed IS NOT NULL)=?
                GROUP BY g.rowid ORDER BY g.rowid DESC""", (self.scope, archived)):
            lines.append(self.headline(uid, title, result, done, total, states.get(uid)))
            if result is not None:
                lines.append('  成果 · ' + result)
        return '\n'.join(lines) or '暂无任务'

    def describe(self, uid):
        title, result = self.goal(uid)
        deps = self.dependencies(uid)
        count = sum(ended is not None for _, _, ended, _ in deps)
        attempts = self.attempts(uid)
        current = self.active(attempts) or (attempts[-1] if attempts else None)
        lines = [self.headline(uid, title, result, count, len(deps), current.status if current else None)]
        lines.extend(f'  {kind} {i} · {"已完成" if ended is not None else "未完成"} · {name}'
                     for i, name, ended, kind in deps)
        lines.extend(f'  Run {r.id} · {r.session} · {r.mode} · {r.status}' for r in attempts)
        lines.extend('  进展 · ' + body for (body,) in self.db.execute(
            'SELECT body FROM local_task_notes WHERE goal=? ORDER BY rowid', (uid,)))
        if result is not None:
            lines.append('  成果 · ' + result)
        return '\n'.join(lines)

    def execute(self, online, arg):
        verb, _, args = arg.partition(' ')
        args = args.strip()
        uid, _, rest = args.partition(' ')
        rest = rest.strip()
        if verb in ('', 'help'):
            return HELP
        readonly = verb in ('list', 'archive', 'show')
        with transaction(self.db, immediate=not readonly):
            if not self.db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='local_task_goals'").fetchone():
                if readonly:
                    if verb in ('list', 'archive') and not args:
                        return '暂无任务'
                    raise ValueError('当前工作区没有该任务')
                install(self.db)
            if verb in ('list', 'archive') and not args:
                return self.listing(verb == 'archive')
            if verb == 'new':
                return self.create(args)
            if verb == 'split' and uid:
                return self.create(rest, uid)
            if verb == 'show' and not rest:
                return self.describe(uid)
            if verb in ('depend', 'undepend'):
                return self.edge(uid, rest, verb == 'undepend')
            if verb == 'link':
                return self.link(uid, rest)
            if verb == 'note':
                self.goal(uid, editable=True)
                self.db.execute('INSERT INTO local_task_notes VALUES(?,?,?)', (uid, time.time(), content(rest)))
                return '已记录进展'
            if verb == 'done':
                self.check(uid)
                self.db.execute('UPDATE local_task_goals SET result=?,completed=? WHERE id=?',
                                (content(rest), time.time(), uid))
                return '已验收归档 ' + uid
            if verb not in ('run', 'bg'):
                raise ValueError(HELP)
            if not online:
                raise ValueError('执行需要 --online')
            title = self.check(uid)
        prompt = title if not rest else f'目标：{title}\n本次要求：{content(rest)}'
        # Recheck dependencies and ownership under the same write lock as Run creation.
        run = self.manager.start_local_run(self.key, prompt, background=verb == 'bg',
                                           on_claim=lambda rid: self.link(uid, rid))
        return '已启动 Run ' + run


@contextmanager
def start():
    yield {'/task': lambda manager, key, online, arg: Board(manager, key).execute(online, arg)}
