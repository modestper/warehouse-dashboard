import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

SOURCE = Path(__file__).resolve().parents[1] / 'scripts' / 'align_warehouse_resources.sh'
FAKE_DOCKER = r'''
import json, os, pathlib, shutil, sys
args = sys.argv[1:]
with open(os.environ['MOCK_LOG'], 'a') as handle:
    handle.write(json.dumps(args) + '\n')
mode = os.environ.get('MOCK_MODE', '')
config = pathlib.Path(os.environ['MOCK_CONFIG'])
if args[0] == 'inspect':
    fmt = args[2]
    if '.State.Running' in fmt:
        print('true')
    elif '.Config.Env' in fmt:
        print('NEO4J_AUTH=do-not-print-this')
        if mode == 'env':
            print('NEO4J_server_memory_heap_max__size=1G')
    elif '"/conf"' in fmt:
        print('/mock/conf' if mode == 'mount' else '')
    elif '"/data"' in fmt:
        print('/data/zc/datasets/warehouse/neo4j_ab/embodied_warehouse')
    elif '"Memory"' in fmt:
        print('{"Memory":0,"MemorySwap":0,"NanoCpus":0,"CpuQuota":0,"CpuPeriod":0}')
    else:
        print('Memory=6442450944 MemorySwap=-1 NanoCpus=4000000000')
elif args[0] == 'cp':
    shutil.copyfile(config, args[-1])
elif args[0] == 'exec':
    command = args[args.index('embodied_warehouse') + 1:]
    if command[0] == 'neo4j-admin':
        sys.exit(1 if mode == 'invalid' else 0)
    elif command[2].startswith('printf'):
        print('/var/lib/neo4j/conf', end='')
    elif command[2].startswith('cat >'):
        config.write_bytes(sys.stdin.buffer.read())
    else:
        sys.exit('unsupported mock exec: ' + repr(command))
elif args[0] == 'update' and mode == 'update-fail':
    sys.exit(1)
elif args[0] not in ('stop', 'update', 'start'):
    sys.exit('unsupported mock command: ' + repr(args))
'''

class AlignWarehouseTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix='warehouse-align-test-')
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        (self.root / 'scripts').mkdir()
        (self.root / 'bin').mkdir()
        self.script = self.root / 'scripts' / SOURCE.name
        shutil.copyfile(SOURCE, self.script)
        docker = self.root / 'bin' / 'docker'
        docker.write_text('#!' + sys.executable + '\n' + FAKE_DOCKER)
        docker.chmod(0o700)
        self.config = self.root / 'neo4j.conf'
        self.original = '# retained\nserver.bolt.enabled=true\nserver.memory.pagecache.size=512M\nserver.memory.heap.max_size=1G\ndbms.memory.transaction.total.max=512M\n'
        self.config.write_text(self.original)
        self.log = self.root / 'docker.jsonl'
        self.rebuild_log = self.root / 'rebuild-args.txt'
        runner = self.root / 'run_in_lade.sh'
        runner.write_text('#!/usr/bin/env bash\nprintf "%s\\n" "$@" > "$MOCK_REBUILD_LOG"\n')
        runner.chmod(0o700)

    def run_script(self, mode='', apply=True):
        env = dict(os.environ, PATH=str(self.root / 'bin') + ':' + os.environ['PATH'],
                   MOCK_CONFIG=str(self.config), MOCK_LOG=str(self.log), MOCK_MODE=mode,
                   MOCK_REBUILD_LOG=str(self.rebuild_log))
        result = subprocess.run(['bash', str(self.script), '--apply' if apply else '--dry-run'],
                                env=env, text=True, capture_output=True)
        self.assertNotIn('do-not-print-this', result.stdout + result.stderr)
        commands = [json.loads(line) for line in self.log.read_text().splitlines()] if self.log.exists() else []
        return result, commands

    def test_preview_does_not_contact_docker_or_change_config(self):
        result, commands = self.run_script(apply=False)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(commands, [])
        self.assertEqual(self.config.read_text(), self.original)

    def test_success_backs_up_and_orders_validate_stop_update_start(self):
        result, commands = self.run_script()
        self.assertEqual(result.returncode, 0, result.stderr)
        verbs = [command[0] for command in commands]
        self.assertLess(verbs.index('cp'), verbs.index('stop'))
        validation = next(i for i, command in enumerate(commands) if 'validate-config' in command)
        self.assertLess(validation, verbs.index('stop'))
        self.assertEqual([v for v in verbs if v in ('stop', 'update', 'start')], ['stop', 'update', 'start'])
        self.assertIn(['update', '--cpus=4', '--memory=6g', '--memory-swap=-1', 'embodied_warehouse'], commands)
        self.assertIn('server.bolt.enabled=true', self.config.read_text())
        self.assertNotIn('dbms.memory.transaction.total.max=', self.config.read_text())
        for key in ('heap.initial_size', 'heap.max_size', 'pagecache.size'):
            self.assertEqual(self.config.read_text().count('server.memory.' + key + '=2G'), 1)
        backups = list((self.root / 'data' / 'codex_ops').glob('*/neo4j.conf.before'))
        self.assertEqual(len(backups), 1)
        self.assertEqual(backups[0].read_text(), self.original)

    def test_failed_validation_restores_config_without_stop(self):
        result, commands = self.run_script('invalid')
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(self.config.read_text(), self.original)
        self.assertFalse(any(command[0] in ('stop', 'update', 'start') for command in commands))

    def test_environment_override_delegates_to_rebuild_before_mutation(self):
        result, commands = self.run_script('env')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.rebuild_log.read_text().splitlines(),
                         ['python', '-B', str(self.root / 'ops' / 'align_warehouse_resources.py'), '--apply'])
        self.assertEqual(self.config.read_text(), self.original)
        self.assertFalse(any(command[0] in ('cp', 'exec', 'stop', 'update', 'start') for command in commands))

    def test_conf_mount_stops_before_mutation(self):
        result, commands = self.run_script('mount')
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(self.config.read_text(), self.original)
        self.assertFalse(any(command[0] in ('cp', 'exec', 'stop', 'update', 'start') for command in commands))

    def test_failed_resource_update_reports_stopped_state_without_start(self):
        result, commands = self.run_script('update-fail')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('目前已停止', result.stderr)
        self.assertNotIn('start', [command[0] for command in commands])

    def test_rewrite_handles_duplicates_and_missing_final_newline(self):
        self.config.write_text('# keep\nserver.bolt.enabled=true\n  server.memory.heap.max_size = 1G\nserver.memory.heap.max_size=8G\ndbms.memory.transaction.total.max=512M')
        command = ['bash', '-c', 'source "$1"; rewrite_config "$2"', '_', str(self.script), str(self.config)]
        first = subprocess.run(command, text=True, capture_output=True, check=True).stdout
        self.config.write_text(first)
        second = subprocess.run(command, text=True, capture_output=True, check=True).stdout
        self.assertEqual(first, second)
        self.assertEqual(first.count('server.memory.heap.max_size=2G'), 1)
        self.assertIn('# keep\nserver.bolt.enabled=true\n', first)
        self.assertNotIn('dbms.memory.transaction.total.max=', first)

if __name__ == '__main__':
    unittest.main(verbosity=2)
