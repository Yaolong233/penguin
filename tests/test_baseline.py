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
        self.assertEqual(rows[3]['run_status'], 'CANCELLED')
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
            entry = Path(__file__).resolve().parents[1] / 'penguin'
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

    async def test_full_suite_coverage_and_compression(self):
        report = await baseline.evaluate(baseline.ALL, 1)
        self.assertEqual(report['passed'], 34, [r for r in report['results'] if not r['passed']])
        self.assertEqual(len(set(row['id'] for row in report['results'])), 34)
        self.assertEqual(len(report['domains']), 8)
        self.assertEqual([g['planned'] for g in report['groups'].values()], [5] * 6)
        self.assertEqual(report['real_model'], 'unverified')
        compression = await baseline.evaluate(list(baseline.COMPRESSION), 1)
        self.assertEqual(compression['passed'], 3)
        self.assertEqual([r['final_recall'] for r in compression['results']], [1, 0, 1])

    async def test_skips_are_not_passes(self):
        with patch(
            'baseline.scenario',
            side_effect=[PermissionError(), NotImplementedError(), asyncio.TimeoutError()],
        ):
            report = await baseline.evaluate(['single', 'team', 'failure'], 1)
        self.assertEqual(
            (report['planned'], report['covered'], report['blocked'], report['uncovered'], report['failed']),
            (3, 1, 1, 1, 1),
        )
        self.assertEqual(report['completion'], 0)

    async def test_rerun_and_comparison(self):
        with tempfile.TemporaryDirectory() as directory:
            report = Path(directory) / 'report.json'

            async def wrong(*args, **kwargs):
                return baseline.response('sensitive-sentinel')

            with patch.object(baseline.Script, '__call__', wrong), contextlib.redirect_stdout(io.StringIO()):
                status = await baseline.main(['single', '--repeat', '1', '--save', str(report)])
            self.assertEqual(status, 1)
            old = json.loads(report.read_text())
            self.assertNotIn('sensitive-sentinel', str(old))
            self.assertTrue(old['results'][0]['trace'])
            self.assertEqual(old['results'][0]['outcome'], 'decision_error')
            for flag in ('--rerun-failed', '--compare'):
                output = io.StringIO()
                with contextlib.redirect_stdout(output):
                    self.assertEqual(await baseline.main([flag, str(report), '--repeat', '1', '--json']), 0)
                fresh = json.loads(output.getvalue())
                self.assertEqual(fresh['planned'], 1)
                if flag == '--compare':
                    self.assertEqual(fresh['comparison']['improved'], ['single'])
            old['results'][0]['case'] = 'arbitrary_task'
            report.write_text(json.dumps(old))
            with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                await baseline.main(['--rerun-failed', str(report)])

    async def test_revoked_information_in_intermediate_request_fails(self):
        import sharing

        original = sharing.inject

        def leak(run, messages):
            result = original(run, messages)
            if len(run.shared) == 1:
                result[-1]['content'] += 'fixture_amber_42'
            return result

        with patch('sharing.inject', leak):
            report = await baseline.evaluate(['M04'], 1)
        self.assertEqual(report['failed'], 1)
        self.assertEqual(report['results'][0]['reason'], 'revoked_leak')
        self.assertNotIn('fixture_amber_42', str(report))
