"""Launcher smoke checks with no downloads, personal settings or credentials."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from scripts import setup_cli


ROOT = Path(__file__).resolve().parents[1]


class StartTests(unittest.TestCase):
    def test_demo_from_another_directory(self):
        with tempfile.TemporaryDirectory() as tmp:
            result = subprocess.run([ROOT / 'start.sh'], cwd=tmp, input='3\n', text=True,
                                    capture_output=True, check=True, env=dict(os.environ, HOME=tmp))
            self.assertIn('update.md:2', result.stdout)
            self.assertFalse((Path(tmp) / '.config').exists())

    def test_bad_mode(self):
        result = subprocess.run([ROOT / 'start.sh', 'unknown'], capture_output=True)
        self.assertEqual(result.returncode, 2)

    def test_endpoints(self):
        self.assertTrue(setup_cli.validate('http://[::1]:11434/v1', 'local'))
        self.assertFalse(setup_cli.validate('https://example.org/v1', 'remote'))
        for address in ('http://example.org', 'https://foo@host', 'https://host?key=x',
                        'https://host:bad', 'https://host/chat/completions', 'https://host\n'):
            with self.subTest(address=address), self.assertRaises(ValueError):
                setup_cli.validate(address, 'test')

    def test_configuration_and_reuse(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ), \
                patch.object(setup_cli, 'CONFIG', Path(tmp) / 'cli.json'), \
                patch.object(setup_cli, 'WORKSPACE', Path(tmp) / 'notes'), \
                patch('os.execv') as launch, patch('builtins.print'):
            setup_cli.CONFIG.write_text('broken')
            with patch('sys.argv', ['launcher', 'cli']), patch('builtins.input', side_effect=['1', 'local']):
                os.environ['ASSISTANT_API_KEY'] = 'not-for-local'
                setup_cli.main()
                self.assertNotIn('ASSISTANT_API_KEY', os.environ)
                setup_cli.main()
                self.assertEqual(launch.call_count, 2)
            with patch('sys.argv', ['launcher', 'setup']), patch('builtins.input', side_effect=['3', 'remote']), \
                    patch('sys.stdin.isatty', return_value=True), patch('getpass.getpass', return_value='fixture'):
                setup_cli.main()
                self.assertEqual(os.environ['ASSISTANT_API_KEY'], 'fixture')
                self.assertEqual(json.loads(setup_cli.CONFIG.read_text()),
                                 {'url': 'https://api.openai.com/v1', 'model': 'remote'})
                self.assertEqual(setup_cli.CONFIG.stat().st_mode & 0o077, 0)

    def test_corrupt_download_never_opens(self):
        with tempfile.TemporaryDirectory() as tmp:
            for name, body in {
                'uname': 'case "$1" in -s) echo Darwin;; -m) echo arm64;; esac',
                'curl': 'for file do :; done; echo corrupted > "$file"',
                'open': 'touch "$HOME/launched"',
            }.items():
                path = Path(tmp) / name
                path.write_text('#!/bin/sh\n' + body + '\n')
                path.chmod(0o700)
            env = dict(os.environ, HOME=tmp, PATH=tmp + os.pathsep + os.environ['PATH'])
            result = subprocess.run([ROOT / 'start.sh', 'desktop'], env=env, capture_output=True, text=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn('安装包校验失败', result.stderr)
            self.assertFalse((Path(tmp) / 'launched').exists())
            self.assertFalse(list(Path(tmp).rglob('.install.*')))
