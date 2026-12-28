"""Black-box CLI checks and fault injection for the offline baseline."""

import asyncio
import contextlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import baseline


class Baseline(unittest.IsolatedAsyncioTestCase):
    async def test_comparison(self):
        report = await baseline.evaluate(list(baseline.CASES), 2)
        self.assertEqual(report['passed'], 12, report)
        rows = report['results']
        self.assertEqual([r['case'] for r in rows[:6]], [r['case'] for r in rows[6:][::-1]])
        self.assertEqual([r['evidence'] for r in rows[:3]], [2, 2, 1])
        self.assertEqual([r['model_calls'] for r in rows[:2]], [2, 6])
        self.assertEqual(rows[3]['task_status'], 'CANCELLED')
        self.assertEqual(rows[4]['model_calls'], 1)

    async def test_failure_exit_and_reporting(self):
        async def wrong(self, *args, **kwargs):
            return baseline.response('private-sentinel')

        output = io.StringIO()
        with patch.object(baseline.Script, '__call__', wrong), contextlib.redirect_stdout(output):
            status = await baseline.main(['single', '--repeat', '1', '--json'])
        self.assertEqual(status, 1)
        self.assertNotIn('private-sentinel', output.getvalue())
        row = json.loads(output.getvalue())['results'][0]
        self.assertEqual(row['reason'], 'unsupported_answer')

    async def test_detects_broken_plugin_filter(self):
        from tool_registry import load_plugins

        with patch('application.load_plugins', lambda paths, disabled: load_plugins(paths)):
            report = await baseline.evaluate(['plugin'], 1)
        self.assertEqual(report['results'][0]['reason'], 'plugin_executed')

    async def test_timeout_is_not_success(self):
        with patch('baseline.scenario', side_effect=asyncio.TimeoutError()):
            report = await baseline.evaluate(['team'], 1)
        self.assertEqual(report['failed'], 1)
        self.assertEqual(report['results'][0]['reason'], 'timeout')

    def test_no_user_config_network_or_dependencies(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)
            (path / '.penguin').mkdir()
            (path / '.penguin' / 'USER.md').write_bytes(b'x' * 70000)
            entry = Path(__file__).resolve().with_name('penguin')
            result = subprocess.run(
                [sys.executable, '-B', '-S', str(entry), '--eval', 'single', '--json', '--repeat', '1'],
                cwd=path,
                env={**os.environ, 'HOME': folder, 'ASSISTANT_BASE_URL': 'https://example.invalid'},
                text=True,
                capture_output=True,
                timeout=15,
            )
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertEqual(json.loads(result.stdout)['passed'], 1)
            self.assertEqual(list(path.iterdir()), [path / '.penguin'])
