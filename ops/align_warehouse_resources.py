"""Recreate embodied_warehouse with updated memory environment and resource limits.

Only --apply changes Docker. Configuration, mounted data, ports, authentication,
startup commands and the original writable layer are preserved. The stopped
original container remains as a backup with automatic restart disabled.
"""
from __future__ import annotations

import argparse
import copy
from datetime import datetime
import http.client
import io
import json
from pathlib import Path
import re
import sys
import tarfile
from urllib.parse import quote, urlencode
import uuid

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
from ops import unlimit_neo4j_containers as base

TARGET = 'embodied_warehouse'
DATA_SOURCE = '/data/zc/datasets/warehouse/neo4j_ab/embodied_warehouse'
RESOURCES = dict(NanoCpus=4_000_000_000, CpuQuota=0, CpuPeriod=0,
                 Memory=6 * 1024**3, MemorySwap=-1)
ENVIRONMENT = {
    'NEO4J_server_memory_heap_initial__size': '2G',
    'NEO4J_server_memory_heap_max__size': '2G',
    'NEO4J_server_memory_pagecache_size': '2G',
    # Empty values suppress inherited overrides, leaving the 70% default.
    'NEO4J_dbms_memory_transaction_total_max': '',
    'HEAP_SIZE': '',
}
SETTINGS = base.SETTINGS | {'dbms.memory.transaction.total.max'}


def public_error(error):
    if isinstance(error, base.DockerError):
        return f'Docker API 请求失败（HTTP {error.status}）'
    if isinstance(error, base.MigrationError):
        return str(error)
    return type(error).__name__


def rewritten_archive(raw):
    with tarfile.open(fileobj=io.BytesIO(raw)) as archive:
        members = archive.getmembers()
        if len(members) != 1 or not members[0].isfile() or members[0].size > 4 * 1024**2:
            raise base.MigrationError('配置归档不是单个普通文件；尚未修改容器')
        member = copy.copy(members[0])
        original = archive.extractfile(members[0]).read()
    kept = []
    for line in original.decode('utf-8').splitlines(keepends=True):
        match = re.match(r'^\s*([^#\s=]+)\s*=\s*(.*?)\s*$', line)
        if match and match[1] in SETTINGS:
            continue
        if match and match[1] in ('server.jvm.additional', 'dbms.jvm.additional') and base.JVM_OVERRIDE.search(match[2]):
            raise base.MigrationError('配置包含独立 JVM 内存/CPU 参数；尚未修改容器')
        kept.append(line)
    text = ''.join(kept)
    if text and not text.endswith('\n'):
        text += '\n'
    text += ('server.memory.heap.initial_size=2G\n'
             'server.memory.heap.max_size=2G\n'
             'server.memory.pagecache.size=2G\n')
    updated = text.encode('utf-8')
    member.name = Path(member.name).name
    member.size = len(updated)
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode='w') as archive:
        archive.addfile(member, io.BytesIO(updated))
    return buffer.getvalue(), updated != original


def create_payload(original):
    if original.get('Name') != '/' + TARGET:
        raise base.MigrationError('只允许处理 embodied_warehouse；尚未修改容器')
    data = next((m for m in original.get('Mounts', []) if m['Destination'] == '/data'), None)
    if not data or data.get('Type') != 'bind' or data.get('Source') != DATA_SOURCE:
        raise base.MigrationError('目标 /data 与已核实目录不一致；尚未修改容器')
    ports = original['HostConfig'].get('PortBindings') or {}
    for key, expected in (('7474/tcp', '58474'), ('7687/tcp', '58687')):
        if not ports.get(key) or any(row.get('HostPort') != expected for row in ports[key]):
            raise base.MigrationError('目标 HTTP/Bolt 端口与已核实配置不一致；尚未修改容器')
    # Reuse the existing migration preflight and exact anonymous-volume handling.
    payload = base.create_payload(original)
    for key in base.RESOURCE_DEFAULTS:
        if key in original['HostConfig']:
            payload['HostConfig'][key] = copy.deepcopy(original['HostConfig'][key])
    payload['HostConfig'].update(RESOURCES)
    reservation = payload['HostConfig'].get('MemoryReservation') or 0
    if reservation > RESOURCES['Memory']:
        raise base.MigrationError('现有内存软限制超过 6 GiB；尚未修改容器')
    env = base.environment({'Config': payload})
    env.update(ENVIRONMENT)
    payload['Env'] = [key + '=' + value for key, value in env.items()]
    # Let Docker regenerate its default hostname; retain explicitly chosen names.
    if payload.get('Hostname') == original['Id'][:12]:
        payload['Hostname'] = ''
    return payload


def aligned(original, configs):
    env = base.environment(original)
    return (all(original['HostConfig'].get(k) == v for k, v in RESOURCES.items())
            and all(env.get(k, '') == v for k, v in ENVIRONMENT.items())
            and not any(config['changed'] for config in configs))


def verify_replacement(original, current, payload):
    if base.mount_identity(current) != base.mount_identity(original):
        raise base.MigrationError('新旧容器挂载不一致，拒绝启动数据库')
    if current['HostConfig'].get('PortBindings') != original['HostConfig'].get('PortBindings'):
        raise base.MigrationError('新旧容器端口不一致，拒绝启动数据库')
    if any(current['HostConfig'].get(k) != v for k, v in RESOURCES.items()):
        raise base.MigrationError('替代容器资源限额不匹配，拒绝启动数据库')
    if base.environment(current) != base.environment({'Config': payload}):
        raise base.MigrationError('替代容器环境变量不匹配，拒绝启动数据库')


def replace(docker, original, configs, payload, backup_name, backup_dir):
    old = base.container_path(original)
    running = bool(original.get('State', {}).get('Running'))
    renamed = stopped = configs_changed = False
    new_id = None
    try:
        if running:
            stopped = True
            docker.request('POST', old + '/stop?t=120')
        if docker.request('GET', old + '/json').get('State', {}).get('Running'):
            raise base.MigrationError('原容器仍在运行，未创建替代容器')
        snapshot = docker.request('POST', '/commit?' + urlencode({
            'container': original['Id'], 'repo': 'neo4j-before-resource-align',
            'tag': backup_name.lower(), 'pause': 'false'}))['Id']
        docker.request('POST', old + '/rename?' + urlencode({'name': backup_name}))
        renamed = True
        docker.request('POST', old + '/update', {'RestartPolicy': {'Name': 'no', 'MaximumRetryCount': 0}})
        payload = copy.deepcopy(payload)
        payload['Image'] = snapshot
        new_id = docker.request('POST', '/containers/create?' + urlencode({'name': TARGET}), payload)['Id']
        current = docker.request('GET', '/containers/' + new_id + '/json')
        verify_replacement(original, current, payload)
        configs_changed = True
        base.write_configs(docker, {'Id': new_id}, configs, 'updated')
        if running:
            docker.request('POST', '/containers/' + new_id + '/start')
            base.wait_ready(docker, new_id, original['HostConfig']['PortBindings']['7687/tcp'])
        return dict(status='updated', name=TARGET, container_id=new_id, backup=backup_name,
                    snapshot=snapshot, backup_dir=str(backup_dir), was_running=running)
    except (Exception, KeyboardInterrupt) as failure:
        try:
            if new_id:
                current = docker.request('GET', '/containers/' + new_id + '/json')
                if current.get('State', {}).get('Running'):
                    docker.request('POST', '/containers/' + new_id + '/stop?t=120')
                # No force deletion and no volume deletion; a failed stop blocks recovery.
                docker.request('DELETE', '/containers/' + new_id + '?v=false&force=false')
            if configs_changed:
                base.write_configs(docker, original, configs, 'original')
            if renamed:
                docker.request('POST', old + '/rename?' + urlencode({'name': TARGET}))
                docker.request('POST', old + '/update', {
                    'RestartPolicy': original['HostConfig'].get('RestartPolicy', {'Name': 'no'})})
            if running and stopped and not docker.request('GET', old + '/json').get('State', {}).get('Running'):
                docker.request('POST', old + '/start')
        except Exception as recovery:
            raise base.MigrationError(
                f'重建失败且自动恢复未完成，请保留现有容器并检查 {backup_dir}；'
                f'恢复错误：{public_error(recovery)}') from failure
        raise base.MigrationError(f'重建失败，原容器已恢复：{public_error(failure)}') from failure


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--apply', action='store_true')
    mode.add_argument('--dry-run', action='store_true')
    args = parser.parse_args(argv)
    docker = base.Docker()
    original = docker.request('GET', '/containers/' + quote(TARGET, safe='') + '/json?size=true')
    payload = create_payload(original)
    configs = base.read_configs(docker, original)
    for config in configs:
        config['updated'], config['changed'] = rewritten_archive(config['original'])
    listing = docker.request('GET', '/containers/json?all=true')
    base.check_shared_data(original, listing)
    for config in configs:
        for mount in original.get('Mounts', []):
            target = mount['Destination'].rstrip('/')
            if (config['path'] == target or config['path'].startswith(target + '/')) and not mount.get('RW'):
                raise base.MigrationError('配置挂载只读；尚未修改容器')
    print(json.dumps(dict(name=TARGET, action='skip' if aligned(original, configs) else 'recreate',
        resources=RESOURCES, memory_environment=ENVIRONMENT,
        ports=original['HostConfig']['PortBindings']), ensure_ascii=False), flush=True)
    if aligned(original, configs):
        print('目标配置已经一致，无需重建。')
        return 0
    if not args.apply:
        print('预览完成；使用 --apply 重建，保留旧容器和全部数据挂载。')
        return 0
    backup_name = TARGET + '-before-align-' + datetime.now().strftime('%Y%m%d-%H%M%S') + '-' + uuid.uuid4().hex[:6]
    backup_dir = ROOT / 'data' / 'codex_ops' / backup_name
    backup_dir.mkdir(parents=True, exist_ok=False, mode=0o700)
    private = backup_dir / 'inspect.json'
    private.write_text(json.dumps(original, indent=2))
    private.chmod(0o600)
    for index, config in enumerate(configs):
        path = backup_dir / f'config-{index}.tar'
        path.write_bytes(config['original'])
        path.chmod(0o600)
    print(f'私有恢复资料：{backup_dir}', flush=True)
    result = replace(docker, original, configs, payload, backup_name, backup_dir)
    report = backup_dir / 'result.json'
    report.write_text(json.dumps(result, indent=2, ensure_ascii=False))
    report.chmod(0o600)
    print(f'资源已对齐；原容器保留为 {backup_name}。', flush=True)
    if result['was_running']:
        print('替代容器 Bolt 已就绪；请用 SHOW SETTINGS 核对内存生效值。', flush=True)
    return 0


if __name__ == '__main__':
    try:
        raise SystemExit(main())
    except (base.MigrationError, OSError, http.client.HTTPException) as exc:
        raise SystemExit('未完成：' + public_error(exc))
