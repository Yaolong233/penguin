import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import assistant as app


class Checks(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.data = self.root / 'data'
        self.data.mkdir()
        (self.data / 'log.md').write_text('一\n二')
        self.ws = app.Workspace(self.data)

    def session(self, name='main', ws=None):
        s = app.Sessions(self.root / 'db', ws or self.ws, name)
        self.addCleanup(s.db.close)
        return s

    def test_range(self):
        self.assertEqual(self.ws.find_files('log'), 'log.md')
        self.assertEqual(self.ws.read_file('log.md', 2).splitlines()[-1], '2| 二')

    def test_restrictions(self):
        outside = self.root / 'outside.md'
        outside.write_text('private')
        (self.data / 'link.md').symlink_to(outside)
        (self.data / 'folder').symlink_to(self.root)
        (self.data / '.hidden.md').write_text('private')
        (self.data / 'big.md').write_bytes(b'x' * (app.LIMIT+1))
        for p in ['../outside.md', str(outside), 'link.md', 'folder/outside.md',
                  '.hidden.md', 'big.md', 'db.sqlite3']:
            with self.subTest(path=p):
                result = self.ws.call('read_file', json.dumps({'path': p}))
                self.assertTrue(result.startswith('工具失败'))

    def test_unknown_tool(self):
        self.assertTrue(self.ws.call('exec', '{}').startswith('工具失败'))

    def test_response_pairing(self):
        captured = []
        def send(request, timeout):
            payload = json.loads(request.data)
            captured.append(payload)
            self.assertEqual(request.get_header('Authorization'), 'Bearer fake')
            self.assertEqual(request.full_url, 'https://example.invalid/v1/chat/completions')
            if len(captured) == 1:
                choice = dict(finish_reason='tool_calls', message=dict(tool_calls=[
                    dict(id='x1', type='function', function=dict(name='read_file',
                         arguments=json.dumps(dict(path='log.md'))))]))
            else:
                choice = dict(finish_reason='stop', message=dict(content='二 [log.md:2]'))
            return io.BytesIO(json.dumps(dict(choices=[choice])).encode())
        with patch.dict(os.environ, ASSISTANT_MODEL='fake', ASSISTANT_API_KEY='fake',
                        ASSISTANT_BASE_URL='https://example.invalid/v1'), \
             patch('urllib.request.build_opener') as build:
            build.return_value.open.side_effect = send
            self.session().ask('看第二行', self.ws, trace=lambda _: None)
        self.assertEqual(len(captured), 2)
        self.assertEqual(len(captured[0]['tools']), 2)
        observation = captured[1]['messages'][-1]
        self.assertEqual(observation['tool_call_id'], 'x1')
        self.assertIn('2| 二', observation['content'])

    def test_sessions(self):
        session = self.session()
        for i in range(8):
            session.ask(str(i), self.ws, lambda _: dict(finish_reason='stop', message=dict(content='ok')))
        saved = self.session().recent()
        self.assertEqual(len(saved), 12)
        self.assertEqual(saved[0]['content'], '2')
        self.assertEqual(self.session('other').recent(), [])
        self.assertEqual(self.session(ws=app.Workspace(self.root)).recent(), [])

    def test_refused(self):
        session = self.session()
        with patch.object(self.ws, 'call') as call:
            with self.assertRaises(ValueError):
                session.ask('q', self.ws, lambda m: dict(app.demo(m), finish_reason='refusal'))
            call.assert_not_called()
        self.assertEqual(session.recent(), [])

    def test_stop(self):
        with self.assertRaisesRegex(ValueError, '上限'):
            app.run_turn('q', [], self.ws, lambda m: app.demo([]), lambda _: None, budget=2)


if __name__ == '__main__':
    unittest.main()
