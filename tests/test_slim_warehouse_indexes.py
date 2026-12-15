"""Verify the terminal migration wrapper without accessing Docker or Neo4j."""
import os
from pathlib import Path
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]


class SlimIndexesCommandTests(unittest.TestCase):
    def run_command(self, *args, shell_exit=0):
        with tempfile.TemporaryDirectory() as folder:
            directory = Path(folder)
            log = directory / 'docker.log'
            docker = directory / 'docker'
            docker.write_text('''#!/usr/bin/env bash
printf '%s\\n' "$*" >> "$SLIM_DOCKER_LOG"
case "$1" in
  inspect) printf 'true\\n' ;;
  exec)
    if [[ "$*" == *' cypher-shell '* ]]; then exit "$SLIM_SHELL_EXIT"; fi
    ;;
esac
''')
            docker.chmod(0o700)
            result = subprocess.run(['bash', str(ROOT / 'ops/slim_warehouse_indexes.sh'), *args],
                env={**os.environ, 'PATH': str(directory) + os.pathsep + os.environ['PATH'],
                     'SLIM_DOCKER_LOG': str(log), 'SLIM_SHELL_EXIT': str(shell_exit)},
                text=True, capture_output=True, timeout=10)
            return result, log.read_text().splitlines() if log.exists() else []

    def test_selected_database_uses_fail_fast_and_removes_only_the_staged_file(self):
        result, calls = self.run_command('warehouse-test', 'warehouse-test-db')
        self.assertEqual(result.returncode, 0, result.stderr)
        execute = next(call for call in calls if ' cypher-shell ' in call)
        self.assertIn('exec -it warehouse-test cypher-shell', execute)
        self.assertIn('-d warehouse-test-db --fail-fast --file /tmp/warehouse-slim-indexes-', execute)
        self.assertTrue(calls[-1].startswith('exec warehouse-test rm -f -- /tmp/warehouse-slim-indexes-'))
        self.assertIn('索引清理完成', result.stdout)

    def test_shell_failure_propagates_and_does_not_report_success(self):
        result, calls = self.run_command(shell_exit=9)
        self.assertEqual(result.returncode, 9)
        self.assertNotIn('索引清理完成', result.stdout)
        self.assertTrue(calls[-1].startswith('exec warehouse-million-1109 rm -f -- /tmp/warehouse-slim-indexes-'))

    def test_invalid_target_is_rejected_before_docker_access(self):
        for args in [('bad/name',), ('warehouse-test', 'db;drop'), ('a', 'b', 'c')]:
            with self.subTest(args=args):
                result, calls = self.run_command(*args)
                self.assertEqual(result.returncode, 2)
                self.assertEqual(calls, [])
