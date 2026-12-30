"""Exercise environment-based resource alignment without a Docker daemon."""
import contextlib
import copy
import io
import json
from pathlib import Path
import tarfile
import tempfile
import unittest
from unittest.mock import patch

from ops import align_warehouse_resources as align


def archive(text):
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode='w') as stream:
        member = tarfile.TarInfo('neo4j.conf')
        member.uid = member.gid = 7474
        member.mode = 0o640
        member.size = len(text.encode())
        stream.addfile(member, io.BytesIO(text.encode()))
    return buffer.getvalue()


ORIGINAL_CONFIG = ('# retained\nserver.bolt.enabled=true\nserver.memory.heap.initial_size=512M\n'
                   'server.memory.heap.max_size=1G\nserver.memory.pagecache.size=512M\n'
                   'dbms.memory.transaction.total.max=128M\n')
EXPECTED_CONFIG = ('# retained\nserver.bolt.enabled=true\nserver.memory.heap.initial_size=2G\n'
                   'server.memory.heap.max_size=2G\nserver.memory.pagecache.size=2G\n')


def container(running=True):
    return {
        'Id': 'old-id', 'Name': '/' + align.TARGET, 'Image': 'sha256:original', 'SizeRw': 1024,
        'State': {'Running': running},
        'Config': {'Image': 'neo4j:5.26.32', 'Hostname': 'warehouse-custom',
            'Env': ['NEO4J_AUTH=neo4j/secret-keep-private', 'NEO4J_HOME=/var/lib/neo4j',
                    'NEO4J_server_memory_heap_initial__size=512M',
                    'NEO4J_server_memory_heap_max__size=1G',
                    'NEO4J_server_memory_pagecache_size=512M', 'OTHER=retained'],
            'Cmd': ['neo4j'], 'Entrypoint': ['tini', '-g', '--', '/startup/docker-entrypoint.sh'],
            'Labels': {}, 'Volumes': {'/data': {}, '/logs': {}}},
        'HostConfig': {'NetworkMode': 'default', 'NanoCpus': 0, 'CpuQuota': 0, 'CpuPeriod': 0,
            'Memory': 0, 'MemorySwap': 0, 'MemoryReservation': 0, 'CpuShares': 512,
            'CpusetCpus': '', 'CpusetMems': '', 'MemorySwappiness': 30, 'PidsLimit': 2048,
            'Dns': ['1.1.1.1'], 'Binds': None,
            'Mounts': [{'Type': 'bind', 'Source': align.DATA_SOURCE, 'Target': '/data'}],
            'RestartPolicy': {'Name': 'unless-stopped', 'MaximumRetryCount': 0},
            'PortBindings': {'7474/tcp': [{'HostIp': '127.0.0.1', 'HostPort': '58474'}],
                             '7687/tcp': [{'HostIp': '127.0.0.1', 'HostPort': '58687'}]}},
        'Mounts': [{'Type': 'bind', 'Source': align.DATA_SOURCE, 'Destination': '/data', 'RW': True},
                   {'Type': 'volume', 'Name': 'original-logs', 'Source': '/volumes/logs',
                    'Destination': '/logs', 'RW': True}],
    }


def configs(text=ORIGINAL_CONFIG):
    raw = archive(text)
    updated, changed = align.rewritten_archive(raw)
    return [dict(path='/var/lib/neo4j/conf/neo4j.conf', original=raw, updated=updated, changed=changed)]


class FakeDocker:
    def __init__(self, original=None, failure='', text=ORIGINAL_CONFIG):
        self.original = copy.deepcopy(original or container())
        self.failure = failure
        self.text = text
        self.calls = []
        self.new = None
        self.shared = False

    def request(self, method, path, payload=None, **kwargs):
        self.calls.append((method, path, copy.deepcopy(payload)))
        if path == '/containers/embodied_warehouse/json?size=true' or path == '/containers/old-id/json':
            return copy.deepcopy(self.original)
        if path == '/containers/json?all=true':
            listing = [dict(Id='old-id', State='running', Mounts=self.original['Mounts'])]
            if self.shared:
                listing.append(dict(Id='other-id', State='running', Mounts=self.original['Mounts']))
            return listing
        if method == 'GET' and '/archive?' in path:
            if path.endswith('path=%2Fconf%2Fneo4j.conf'):
                raise align.base.DockerError(404, 'not found')
            return archive(self.text)
        if path == '/containers/old-id/stop?t=120':
            self.original['State']['Running'] = False
            if self.failure == 'stop-old':
                raise align.base.DockerError(500, 'stop response lost')
        elif path.startswith('/commit?'):
            return {'Id': 'sha256:snapshot'}
        elif path.startswith('/containers/old-id/rename?'):
            self.original['Name'] = '/' + path.split('name=')[1]
        elif path == '/containers/old-id/update':
            self.original['HostConfig'].update(copy.deepcopy(payload))
        elif path.startswith('/containers/create?'):
            if self.failure == 'create':
                raise align.base.DockerError(500, 'secret-keep-private')
            self.new = dict(Id='new-id', Config=copy.deepcopy(payload),
                HostConfig=copy.deepcopy(payload['HostConfig']),
                Mounts=copy.deepcopy(self.original['Mounts']), State={'Running': False})
            if self.failure == 'mount':
                self.new['Mounts'] = []
            if self.failure == 'resources':
                self.new['HostConfig']['Memory'] = 0
            if self.failure == 'environment':
                self.new['Config']['Env'].append('HEAP_SIZE=8G')
            return {'Id': 'new-id'}
        elif path == '/containers/new-id/json':
            return copy.deepcopy(self.new)
        elif path == '/containers/new-id/start':
            if self.failure == 'start':
                raise align.base.DockerError(500, 'secret-keep-private')
            self.new['State']['Running'] = True
        elif path == '/containers/new-id/stop?t=120':
            if self.failure == 'stop-new':
                raise align.base.DockerError(500, 'stop failed')
            self.new['State']['Running'] = False
        elif path == '/containers/old-id/start':
            self.original['State']['Running'] = True
        return {}


class PayloadTests(unittest.TestCase):
    def test_updates_memory_environment_and_preserves_auth_ports_and_startup(self):
        original = container()
        before = copy.deepcopy(original)
        payload = align.create_payload(original)
        self.assertEqual(original, before)
        env = align.base.environment({'Config': payload})
        for key, value in align.ENVIRONMENT.items():
            self.assertEqual(env[key], value)
        self.assertEqual(env['NEO4J_AUTH'], 'neo4j/secret-keep-private')
        self.assertEqual(env['OTHER'], 'retained')
        for key in ('Cmd', 'Entrypoint', 'Hostname', 'Labels'):
            self.assertEqual(payload[key], before['Config'][key])
        for key in ('PortBindings', 'RestartPolicy', 'Dns', 'PidsLimit', 'CpuShares', 'MemorySwappiness'):
            self.assertEqual(payload['HostConfig'][key], before['HostConfig'][key])
        for key, value in align.RESOURCES.items():
            self.assertEqual(payload['HostConfig'][key], value)
        self.assertEqual(payload['HostConfig']['Mounts'][0], before['HostConfig']['Mounts'][0])
        self.assertEqual(payload['HostConfig']['Mounts'][1]['Source'], 'original-logs')
        self.assertTrue(payload['HostConfig']['Mounts'][1]['VolumeOptions']['NoCopy'])

    def test_removes_conflicting_transaction_and_legacy_heap_environment(self):
        original = container()
        original['Config']['Env'] += ['HEAP_SIZE=8G', 'NEO4J_dbms_memory_transaction_total_max=64M',
                                     'NEO4J_dbms_memory_heap_max__size=8G']
        env = align.base.environment({'Config': align.create_payload(original)})
        for key in ('HEAP_SIZE', 'NEO4J_dbms_memory_transaction_total_max', 'NEO4J_dbms_memory_heap_max__size'):
            self.assertEqual(env[key], '')

    def test_config_rewrite_preserves_metadata_and_default_transaction_semantics(self):
        updated, changed = align.rewritten_archive(archive(ORIGINAL_CONFIG))
        self.assertTrue(changed)
        with tarfile.open(fileobj=io.BytesIO(updated)) as stream:
            member = stream.getmembers()[0]
            self.assertEqual((member.uid, member.gid, member.mode), (7474, 7474, 0o640))
            self.assertEqual(stream.extractfile(member).read().decode(), EXPECTED_CONFIG)
        _, changed_again = align.rewritten_archive(updated)
        self.assertFalse(changed_again)

    def test_rejects_wrong_target_data_ports_and_jvm_override(self):
        examples = []
        original = container(); original['Name'] = '/embodied_neo4j'; examples.append(original)
        original = container(); original['Mounts'][0]['Source'] = '/other/data'; examples.append(original)
        original = container(); original['HostConfig']['PortBindings']['7687/tcp'][0]['HostPort'] = '1'; examples.append(original)
        original = container(); original['Config']['Env'].append('JAVA_TOOL_OPTIONS=-Xmx8g'); examples.append(original)
        for original in examples:
            with self.subTest(original=original), self.assertRaises(align.base.MigrationError):
                align.create_payload(original)

    def test_default_docker_hostname_is_regenerated(self):
        original = container()
        original['Config']['Hostname'] = original['Id'][:12]
        self.assertEqual(align.create_payload(original)['Hostname'], '')


class LifecycleTests(unittest.TestCase):
    def run_replace(self, docker):
        original = copy.deepcopy(docker.original)
        payload = align.create_payload(original)
        return align.replace(docker, original, configs(), payload, 'backup-old', Path('/private'))

    def test_success_snapshot_after_stop_and_preserves_backup_without_deletions(self):
        docker = FakeDocker()
        with patch.object(align.base, 'wait_ready') as ready:
            result = self.run_replace(docker)
        self.assertEqual(result['status'], 'updated')
        paths = [path for _, path, _ in docker.calls]
        self.assertLess(paths.index('/containers/old-id/stop?t=120'), next(i for i, p in enumerate(paths) if p.startswith('/commit?')))
        created = next(body for _, p, body in docker.calls if p.startswith('/containers/create?'))
        self.assertEqual(created['Image'], 'sha256:snapshot')
        self.assertFalse(any(method == 'DELETE' for method, _, _ in docker.calls))
        self.assertEqual(docker.original['Name'], '/backup-old')
        self.assertEqual(docker.original['HostConfig']['RestartPolicy']['Name'], 'no')
        self.assertTrue(docker.new['State']['Running'])
        ready.assert_called_once()

    def test_failed_create_or_start_restores_original_without_leaking_auth(self):
        for failure in ('create', 'start'):
            docker = FakeDocker(failure=failure)
            with self.subTest(failure=failure), self.assertRaisesRegex(align.base.MigrationError, '原容器已恢复') as error:
                self.run_replace(docker)
            self.assertNotIn('secret-keep-private', str(error.exception))
            self.assertTrue(docker.original['State']['Running'])
            self.assertEqual(docker.original['Name'], '/' + align.TARGET)
            self.assertEqual(docker.original['HostConfig']['RestartPolicy']['Name'], 'unless-stopped')
            deletions = [p for method, p, _ in docker.calls if method == 'DELETE']
            self.assertEqual(deletions, [] if failure == 'create' else ['/containers/new-id?v=false&force=false'])

    def test_lost_original_stop_response_checks_state_and_restarts_original(self):
        docker = FakeDocker(failure='stop-old')
        with self.assertRaisesRegex(align.base.MigrationError, '原容器已恢复'):
            self.run_replace(docker)
        self.assertTrue(docker.original['State']['Running'])
        self.assertFalse(any(p.startswith('/commit?') for _, p, _ in docker.calls))

    def test_wrong_mount_resources_or_environment_is_rejected_before_start(self):
        for failure in ('mount', 'resources', 'environment'):
            docker = FakeDocker(failure=failure)
            with self.subTest(failure=failure), self.assertRaises(align.base.MigrationError):
                self.run_replace(docker)
            self.assertFalse(any(method == 'PUT' or p == '/containers/new-id/start' for method, p, _ in docker.calls))
            self.assertTrue(docker.original['State']['Running'])

    def test_readiness_failure_stops_replacement_before_restoring_original(self):
        docker = FakeDocker()
        with patch.object(align.base, 'wait_ready', side_effect=align.base.MigrationError('timeout')):
            with self.assertRaisesRegex(align.base.MigrationError, '原容器已恢复'):
                self.run_replace(docker)
        paths = [p for _, p, _ in docker.calls]
        self.assertLess(paths.index('/containers/new-id/stop?t=120'), paths.index('/containers/old-id/start'))
        restoration = next(body for method, p, body in docker.calls if method == 'PUT' and p.startswith('/containers/old-id/archive'))
        self.assertEqual(restoration, configs()[0]['original'])

    def test_failed_replacement_stop_never_starts_two_writers(self):
        docker = FakeDocker(failure='stop-new')
        with patch.object(align.base, 'wait_ready', side_effect=align.base.MigrationError('timeout')):
            with self.assertRaisesRegex(align.base.MigrationError, '自动恢复未完成'):
                self.run_replace(docker)
        self.assertFalse(docker.original['State']['Running'])
        self.assertTrue(docker.new['State']['Running'])
        self.assertFalse(any(method == 'DELETE' or p == '/containers/old-id/start' for method, p, _ in docker.calls))

    def test_stopped_original_stays_stopped(self):
        docker = FakeDocker(container(False))
        with patch.object(align.base, 'wait_ready') as ready:
            self.run_replace(docker)
        ready.assert_not_called()
        self.assertFalse(docker.new['State']['Running'])


class EntryPointTests(unittest.TestCase):
    def run_main(self, docker, root, args):
        output = io.StringIO()
        with patch.object(align.base, 'Docker', return_value=docker), patch.object(align, 'ROOT', root), \
                patch.object(align.base, 'wait_ready'), contextlib.redirect_stdout(output):
            result = align.main(args)
        self.assertNotIn('secret-keep-private', output.getvalue())
        return result, output.getvalue()

    def test_dry_run_only_reads_and_does_not_create_backups(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            docker = FakeDocker()
            result, output = self.run_main(docker, root, ['--dry-run'])
            self.assertEqual(result, 0)
            self.assertIn('recreate', output)
            self.assertTrue(all(method == 'GET' for method, _, _ in docker.calls))
            self.assertFalse((root / 'data').exists())

    def test_apply_saves_private_recovery_files_before_stop(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            result, _ = self.run_main(FakeDocker(), root, ['--apply'])
            self.assertEqual(result, 0)
            inspect = next((root / 'data' / 'codex_ops').glob('*/inspect.json'))
            self.assertEqual(inspect.stat().st_mode & 0o777, 0o600)
            self.assertEqual(inspect.parent.stat().st_mode & 0o777, 0o700)
            self.assertEqual(json.loads(inspect.read_text())['Name'], '/' + align.TARGET)
            self.assertTrue((inspect.parent / 'config-0.tar').exists())
            self.assertTrue((inspect.parent / 'result.json').exists())

    def test_aligned_apply_does_not_recreate_again(self):
        original = container()
        original['HostConfig'].update(align.RESOURCES)
        env = align.base.environment(original)
        env.update(align.ENVIRONMENT)
        original['Config']['Env'] = [k + '=' + v for k, v in env.items()]
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            docker = FakeDocker(original, text=EXPECTED_CONFIG)
            result, output = self.run_main(docker, root, ['--apply'])
            self.assertEqual(result, 0)
            self.assertIn('无需重建', output)
            self.assertTrue(all(method == 'GET' for method, _, _ in docker.calls))
            self.assertFalse((root / 'data').exists())

    def test_shared_data_is_rejected_before_any_mutation(self):
        docker = FakeDocker()
        docker.shared = True
        with tempfile.TemporaryDirectory() as folder:
            with self.assertRaisesRegex(align.base.MigrationError, '同一份 /data'):
                self.run_main(docker, Path(folder), ['--apply'])
        self.assertTrue(all(method == 'GET' for method, _, _ in docker.calls))


if __name__ == '__main__':
    unittest.main()
