import asyncio
import codecs
import json
import os
from pathlib import Path
import tempfile
import unittest

from agent import CLI, SessionManager
from assistant import Workspace, make_agent
from file_tools import backups, search
from run_manager import RunManager


class FileTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.ws = Workspace(self.root)
        self.store = SessionManager(':memory:', self.ws)
        self.addCleanup(self.store.db.close)
        self.file = self.root / 'a.md'
        self.logs = []
        self.responses = []
        self.agent = make_agent(
            self.store,
            self.ws,
            self.model,
            trace=lambda _: None,
            config_dir=self.root / 'config',
            allow_effects=['create_file', 'edit_file', 'restore_file'],
        )
        self.m = RunManager(self.agent, lambda k, msg: self.logs.append(msg))
        self.addAsyncCleanup(self.m.close)
        self.key = self.m.key(CLI)

    async def model(self, messages, **opts):
        if messages[-1]['role'] == 'tool':
            self.responses.append(messages[-1]['content'])
            return dict(finish_reason='stop', message=dict(content='ok'))
        fn = dict(name=self.tool, arguments=json.dumps(self.params))
        return dict(finish_reason='tool_calls', message=dict(tool_calls=[dict(id='a', function=fn)]))

    async def action(self, tool, approve=True, before=None, **params):
        self.tool, self.params = tool, params
        self.m.submit(self.key, 'test')
        run = self.m.active[self.key]

        async def finish():
            await run.wait_for_review()
            if approve is None:
                self.assertIsNone(run.review)
            else:
                self.assertIsNotNone(run.review, self.logs)
                if before:
                    before(run.review.preview)
                self.m.control(self.key, '/approve' if approve else '/deny', run.review.code)
            await run.worker

        await asyncio.wait_for(finish(), 3)
        return self.responses[-1]

    async def test_create_edit_restore(self):
        self.assertIn('已写入', await self.action('create_file', path='a.md', content='old\n'))
        self.assertIn('工具失败', await self.action('create_file', None, path='a.md', content='loss'))
        self.assertEqual(self.file.read_text(), 'old\n')

        def check(preview):
            from services import LocalService
            review = LocalService(self.m, online=True).pending_approval('main')
            self.assertTrue(review.side_effect)
            diff = review.file_diff
            self.assertEqual((diff.path, diff.start_line, diff.before_bytes, diff.after_bytes), ('a.md', 1, 4, 4))
            self.assertEqual((diff.removed, diff.added), (('"old\\n"',), ('"new\\n"',)))
            self.assertIn(diff.describe(), preview)
            self.assertIn('- "old', preview)
            self.assertIn('+ "new', preview)
            self.assertEqual(self.file.read_text(), 'old\n')

        result = await self.action('edit_file', before=check, path='a.md', old='old', new='new')
        bid = result.split()[-1]
        self.assertEqual(self.file.read_text(), 'new\n')
        self.assertIn(bid, backups(self.m, self.key))
        restored = await self.action('restore_file', path='a.md', backup_id=bid)
        self.assertIn('备份', restored)
        self.assertEqual(self.file.read_text(), 'old\n')
        await self.action('restore_file', path='a.md', backup_id=restored.split()[-1])
        self.assertEqual(self.file.read_text(), 'new\n')

    async def test_permissions_bom_crlf_and_ambiguous(self):
        self.file.write_bytes(codecs.BOM_UTF8 + b'aaa\r\nline\r\n')
        self.file.chmod(0o640)
        for old in ('aa', 'absent', ''):
            response = await self.action('edit_file', None, path='a.md', old=old, new='no')
            self.assertIn('工具失败', response)
        await self.action('edit_file', path='a.md', old='aaa\nline', new='new\nline')
        self.assertEqual(self.file.read_bytes(), codecs.BOM_UTF8 + b'new\r\nline\r\n')
        self.assertEqual(self.file.stat().st_mode & 0o777, 0o640)

    async def test_refusal_and_concurrent_changes(self):
        await self.action('create_file', False, path='a.md', content='old')
        self.assertFalse(self.file.exists())
        result = await self.action(
            'create_file', before=lambda _: self.file.write_text('current'), path='a.md', content='old'
        )
        self.assertIn('工具失败', result)
        self.assertEqual(self.file.read_text(), 'current')
        result = await self.action(
            'edit_file',
            before=lambda _: self.file.write_text('external'),
            path='a.md',
            old='current',
            new='old',
        )
        self.assertIn('工具失败', result)
        self.assertEqual(self.file.read_text(), 'external')
        self.assertEqual(list(self.root.iterdir()), [self.file])
        self.assertIn('暂无', backups(self.m, self.key))

    async def test_backup_scope_and_stale_restore(self):
        self.file.write_text('a')
        result = await self.action('edit_file', path='a.md', old='a', new='b')
        bid = result.split()[-1]
        original = self.key
        self.key = (CLI, self.store.create(CLI, 'other'))
        self.assertNotIn(bid, backups(self.m, self.key))
        self.assertIn('工具失败', await self.action('restore_file', None, path='a.md', backup_id=bid))
        self.key = original
        self.file.write_text('c')
        self.assertIn('工具失败', await self.action('restore_file', None, path='a.md', backup_id=bid))
        self.assertEqual(self.file.read_text(), 'c')

    async def test_restricted_paths_and_links(self):
        self.file.write_text('abc')
        (self.root / 'link.md').symlink_to(self.file)
        (self.root / 'folder').symlink_to(self.root)
        for path in ('../out.md', 'folder/out.md', '.hidden.txt', 'file.db', str(self.root / 'out.md')):
            self.assertIn('工具失败', await self.action('create_file', None, path=path, content='abc'))
        os.link(self.file, self.root / 'hard.md')
        for path in ('link.md', 'hard.md', 'a.md'):
            self.assertIn('工具失败', await self.action('edit_file', None, path=path, old='a', new='b'))
        self.assertEqual(self.file.read_text(), 'abc')

    def test_search(self):
        self.file.write_text('one\nNeEdLe\n')
        (self.root / '.secret.md').write_text('needle')
        (self.root / 'link.md').symlink_to(self.file)
        result = search(self.root, 'needle')
        self.assertIn('a.md:2 | NeEdLe', result)
        self.assertNotIn('secret', result)
        self.assertNotIn('link.md', result)
        self.assertNotIn('a.md', search(self.root, 'needle', 'other'))

    async def test_backup_belongs_to_one_approved_operation_and_reset_hides_it(self):
        self.file.write_text('old')
        result = await self.action('edit_file', path='a.md', old='old', new='new')
        bid = result.split()[-1]
        row = self.m.db.execute("""SELECT b.legacy_task,r.session,o.name,o.state,d.decision
            FROM file_backups b JOIN operations o ON o.id=b.op JOIN runs r ON r.id=o.run_id
            JOIN tool_decisions d ON d.op=o.id JOIN operation_intents i ON i.op=o.id
            WHERE b.id=? AND b.path=i.path AND b.after_hash=i.expected""", (bid,)).fetchone()
        self.assertEqual(row, (None, self.key[1], 'edit_file', 'SUCCEEDED', 'APPROVED'))
        self.m.reset(self.key)
        self.assertNotIn(bid, backups(self.m, self.key))
        self.assertIn('工具失败', await self.action('restore_file', None, path='a.md', backup_id=bid))
        self.assertEqual(self.file.read_text(), 'new')
