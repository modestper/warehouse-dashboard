"""Remove project CPU/RAM overrides while preserving Neo4j data and configuration.

Preview: ./run_in_lade.sh python ops/unlimit_neo4j_containers.py --all-project
Apply: sudo ./run_in_lade.sh python ops/unlimit_neo4j_containers.py --all-project --apply
"""
from __future__ import annotations

import argparse
import copy
from datetime import datetime
import http.client
import io
import json
import os
from pathlib import Path
import re
import socket
import tarfile
import time
from urllib.parse import quote, urlencode
import uuid


ROOT = Path(__file__).resolve().parents[1]
PROJECT_NAMES = {'neo4j', 'lade-query-neo4j', 'lade-query-neo4j-index', 'warehouse-million-1109'}
SETTINGS = {
    f'{prefix}.memory.{suffix}'
    for prefix in ('server', 'dbms')
    for suffix in ('heap.initial_size', 'heap.max_size', 'pagecache.size')
}
MEMORY_ENV = {'NEO4J_' + key.replace('_', '__').replace('.', '_') for key in SETTINGS}
RESOURCE_DEFAULTS = dict(NanoCpus=0, CpuQuota=0, CpuPeriod=0, CpuShares=0,
    CpusetCpus='', CpusetMems='', Memory=0, MemorySwap=0, MemoryReservation=0,
    KernelMemory=0, KernelMemoryTCP=0, MemorySwappiness=None)
JVM_OVERRIDE = re.compile(r'(?:^|\s)-(?:Xmx|Xms|XX:(?:ActiveProcessorCount|MaxRAM|InitialRAM|MaxRAMPercentage|InitialRAMPercentage)=)')


def is_project_container(name):
    return '-before-unlimit-' not in name and (name in PROJECT_NAMES or name.startswith('warehouse-run-copy-'))


class MigrationError(RuntimeError):
    pass


class DockerError(MigrationError):
    def __init__(self, status, message):
        self.status = status
        super().__init__(message)


class DockerConnection(http.client.HTTPConnection):
    def __init__(self):
        super().__init__('localhost', timeout=180)

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect('/var/run/docker.sock')


class Docker:
    def request(self, method, path, payload=None, *, archive=False):
        connection = DockerConnection()
        try:
            body = payload if isinstance(payload, bytes) else json.dumps(payload).encode() if payload is not None else None
            content_type = 'application/x-tar' if isinstance(payload, bytes) else 'application/json'
            connection.request(method, path, body, {'Content-Type': content_type})
            response = connection.getresponse()
            raw = response.read()
            if response.status >= 400:
                try:
                    message = json.loads(raw).get('message', 'Docker request failed')
                except (ValueError, AttributeError):
                    message = f'Docker HTTP {response.status}'
                raise DockerError(response.status, message)
            return raw if archive else json.loads(raw) if raw else {}
        finally:
            connection.close()


def container_path(container):
    return '/containers/' + quote(container['Id'], safe='')


def environment(container):
    return dict(item.split('=', 1) for item in container['Config'].get('Env') or [] if '=' in item)


def mount_identity(container):
    return {m['Destination']:(m['Type'], m.get('Name') or m.get('Source'), bool(m.get('RW')))
            for m in container.get('Mounts', [])}


def check_shared_data(container, listing):
    data = mount_identity(container).get('/data')
    for other in listing:
        if other['Id']!=container['Id'] and other.get('State')=='running':
            shared = mount_identity(other).get('/data')
            if data and shared and data[:2]==shared[:2]:
                raise MigrationError('另一个运行容器正在使用同一份 /data；尚未修改任何容器')


def cleaned_config(raw):
    text = raw.decode('utf-8')
    kept, removed = [], {}
    for line in text.splitlines(keepends=True):
        match = re.match(r'^\s*([^#\s=]+)\s*=\s*(.*?)\s*$', line)
        if match and match[1] in SETTINGS:
            removed[match[1]] = match[2]
        else:
            if match and match[1] in ('server.jvm.additional', 'dbms.jvm.additional') and JVM_OVERRIDE.search(match[2]):
                raise MigrationError('配置包含单独的 JVM 内存/CPU 启动参数，需要先核对，未修改容器')
            kept.append(line)
    return ''.join(kept).encode(), removed


def clean_archive(raw):
    with tarfile.open(fileobj=io.BytesIO(raw)) as archive:
        members = archive.getmembers()
        if len(members) != 1 or not members[0].isfile() or members[0].size > 4*1024*1024:
            raise MigrationError('neo4j.conf 归档不是单个普通配置文件，未修改容器')
        member = members[0]
        original = archive.extractfile(member).read()
        updated, removed = cleaned_config(original)
    member = copy.copy(member)
    member.name = Path(member.name).name
    member.size = len(updated)
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode='w') as archive:
        archive.addfile(member, io.BytesIO(updated))
    return buffer.getvalue(), removed


def read_configs(docker, container):
    env = environment(container)
    home = env.get('NEO4J_HOME') or '/var/lib/neo4j'
    paths = {home.rstrip('/') + '/conf/neo4j.conf', '/conf/neo4j.conf'}
    if env.get('NEO4J_CONF'):
        paths.add(env['NEO4J_CONF'].rstrip('/') + '/neo4j.conf')
    configs = []
    for path in sorted(paths):
        try:
            raw = docker.request('GET', container_path(container) + '/archive?' + urlencode({'path':path}), archive=True)
        except DockerError as exc:
            if exc.status == 404:
                continue
            raise
        cleaned, removed = clean_archive(raw)
        configs.append(dict(path=path, original=raw, cleaned=cleaned, removed=removed))
    if not configs:
        raise MigrationError('没有找到可读取的 neo4j.conf，未修改容器')
    return configs


def create_payload(container):
    config, host = copy.deepcopy(container['Config']), copy.deepcopy(container['HostConfig'])
    state = container.get('State', {})
    if state.get('Paused') or state.get('Restarting') or host.get('AutoRemove'):
        raise MigrationError('容器暂停、重启中或设置了自动删除，未修改容器')
    if host.get('NetworkMode', 'default') not in ('default', 'bridge', ''):
        raise MigrationError('容器使用自定义网络，需要按原部署配置调整，未修改容器')
    if host.get('VolumesFrom') or host.get('Links') or host.get('ContainerIDFile'):
        raise MigrationError('容器存在继承卷或链接，需要先核对，未修改容器')
    if any(key.startswith('com.docker.compose.') for key in (config.get('Labels') or {})):
        raise MigrationError('容器由 Compose 管理，应调整原 Compose 配置，未修改容器')
    data = next((m for m in container.get('Mounts', []) if m['Destination']=='/data'), None)
    if not data or data['Type'] not in ('volume','bind') or not data.get('RW'):
        raise MigrationError('未确认 /data 有可读写的持久化挂载，未修改容器')
    if host.get('ReadonlyRootfs'):
        raise MigrationError('容器根文件系统只读，无法恢复默认配置，未修改容器')
    if state.get('Running') and not (host.get('PortBindings') or {}).get('7687/tcp'):
        raise MigrationError('运行容器未发布 Bolt 端口，无法验证就绪，未修改容器')
    if (container.get('SizeRw') or 0) > 512*1024*1024:
        raise MigrationError('容器写层超过 512MiB，需要先核对快照空间，未修改容器')
    env = environment(container)
    for key in ('JAVA_OPTS','JAVA_TOOL_OPTIONS','JDK_JAVA_OPTIONS','NEO4J_server_jvm_additional','NEO4J_dbms_jvm_additional'):
        if JVM_OVERRIDE.search(env.get(key, '')):
            raise MigrationError('环境包含单独的 JVM 内存/CPU 启动参数，需要先核对，未修改容器')
    # Blank overrides also suppress values inherited from the snapshot image.
    config['Env'] = [item.split('=',1)[0]+'=' if item.split('=',1)[0] in MEMORY_ENV else item
                     for item in config.get('Env') or []]
    for key, value in RESOURCE_DEFAULTS.items():
        if key in host:
            host[key] = value
    explicit = {m['Target'] for m in host.get('Mounts') or []}
    explicit.update((host.get('Tmpfs') or {}).keys())
    for bind in host.get('Binds') or []:
        parts = bind.split(':')
        if len(parts) not in (2,3):
            raise MigrationError('存在非标准 bind mount，未修改容器')
        explicit.add(parts[1])
    mounts = host['Mounts'] = list(host.get('Mounts') or [])
    for mount in container.get('Mounts', []):
        if mount['Destination'] in explicit:
            continue
        if mount['Type'] not in ('volume','bind'):
            raise MigrationError('挂载类型需要单独核对，未修改容器')
        entry = dict(Type=mount['Type'], Source=mount.get('Name') or mount['Source'],
                     Target=mount['Destination'], ReadOnly=not mount['RW'])
        if mount['Type']=='volume':
            entry['VolumeOptions'] = {'NoCopy':True}
        elif mount.get('Propagation'):
            entry['BindOptions'] = {'Propagation':mount['Propagation']}
        mounts.append(entry)
    for bindings in (host.get('PortBindings') or {}).values():
        if any(b.get('HostPort') in ('','0',None) for b in bindings or []):
            raise MigrationError('存在动态端口映射，需要先固定原端口，未修改容器')
    return {**config, 'Image':container['Image'], 'HostConfig':host}


def needs_change(container, configs):
    host = container['HostConfig']
    if any(host.get(k) not in (None,0,-1,'') for k in RESOURCE_DEFAULTS):
        return True
    if any(environment(container).get(k) for k in MEMORY_ENV):
        return True
    for config in configs:
        for key,value in config['removed'].items():
            # The official image itself supplies 512M page cache on each start.
            if not (key.endswith('pagecache.size') and value.upper()=='512M'):
                return True
    return False


def write_configs(docker, container, configs, key):
    for config in configs:
        docker.request('PUT', container_path(container) + '/archive?' +
                       urlencode({'path':str(Path(config['path']).parent)}), config[key])


def wait_ready(docker, container_id, ports, timeout=180):
    deadline = time.monotonic()+timeout
    while time.monotonic()<deadline:
        current = docker.request('GET', '/containers/'+container_id+'/json')
        if not current.get('State',{}).get('Running'):
            raise MigrationError('替代容器启动后退出，开始恢复原容器')
        try:
            for binding in ports:
                host = binding.get('HostIp') or '127.0.0.1'
                host = '127.0.0.1' if host=='0.0.0.0' else '::1' if host=='::' else host
                with socket.create_connection((host,int(binding['HostPort'])),timeout=1) as connection:
                    connection.sendall(bytes.fromhex('6060b01700000404000000000000000000000000'))
                    version = connection.recv(4)
                    if len(version)!=4 or version==b'\0'*4:
                        raise OSError('Bolt handshake incomplete')
            return
        except OSError:
            time.sleep(1)
    raise MigrationError('等待 Neo4j Bolt 就绪超时，开始恢复原容器')


def replace(docker, original, configs, payload, backup_name, backup_dir):
    old = container_path(original)
    name = original['Name'].lstrip('/')
    running = bool(original.get('State',{}).get('Running'))
    renamed, new_id, snapshot = False, None, None
    stopped = False
    configs_changed = False
    try:
        if running:
            docker.request('POST',old+'/stop?t=120')
            stopped = True
        if docker.request('GET',old+'/json').get('State',{}).get('Running'):
            raise MigrationError('原容器仍在运行，未创建替代容器')
        snapshot = docker.request('POST','/commit?'+urlencode({'container':original['Id'],
            'repo':'neo4j-before-unlimit','tag':backup_name.lower(),'pause':'false'}))['Id']
        docker.request('POST',old+'/rename?'+urlencode({'name':backup_name}))
        renamed = True
        docker.request('POST',old+'/update',{'RestartPolicy':{'Name':'no','MaximumRetryCount':0}})
        payload = copy.deepcopy(payload)
        payload['Image'] = snapshot
        new_id = docker.request('POST','/containers/create?'+urlencode({'name':name}),payload)['Id']
        current = docker.request('GET','/containers/'+new_id+'/json')
        if mount_identity(current)!=mount_identity(original):
            raise MigrationError('替代容器挂载不一致，拒绝启动数据库')
        configs_changed = True
        write_configs(docker,{'Id':new_id},configs,'cleaned')
        current = docker.request('GET','/containers/'+new_id+'/json')
        if any(current.get('HostConfig',{}).get(k) not in (None,0,'') for k in RESOURCE_DEFAULTS):
            raise MigrationError('替代容器仍有资源配额，拒绝启动数据库')
        if any(environment(current).get(k) for k in MEMORY_ENV):
            raise MigrationError('替代容器仍有内存覆盖变量，拒绝启动数据库')
        if running:
            docker.request('POST','/containers/'+new_id+'/start')
            ports = (original['HostConfig'].get('PortBindings') or {}).get('7687/tcp') or []
            wait_ready(docker,new_id,ports)
        return dict(name=name,status='updated',was_running=running,backup=backup_name,
                    snapshot=snapshot,container_id=new_id,backup_dir=str(backup_dir))
    except Exception as failure:
        try:
            if new_id:
                current = docker.request('GET','/containers/'+new_id+'/json')
                if current.get('State',{}).get('Running'):
                    docker.request('POST','/containers/'+new_id+'/stop?t=120')
                # Only this run's replacement is removed; all volumes are kept.
                docker.request('DELETE','/containers/'+new_id+'?v=false&force=false')
            if configs_changed:
                write_configs(docker,original,configs,'original')
            if renamed:
                docker.request('POST',old+'/rename?'+urlencode({'name':name}))
                docker.request('POST',old+'/update',{'RestartPolicy':original['HostConfig'].get('RestartPolicy',{'Name':'no'})})
            if running and stopped:
                docker.request('POST',old+'/start')
        except Exception as recovery:
            raise MigrationError(f'迁移失败且自动恢复未完成；原容器和数据保留在 {backup_name}，恢复资料：{backup_dir}。原因：{recovery}') from failure
        raise MigrationError(f'{name} 迁移失败，原容器已恢复：{failure}') from failure


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument('--all-project',action='store_true',help='处理已知 Warehouse/LaDe 容器；已无固定覆盖的跳过')
    group.add_argument('--containers',nargs='+',help='只处理明确指定的 Neo4j 容器')
    parser.add_argument('--apply',action='store_true',help='保存私有恢复资料，依次重建；保留原运行/停止状态')
    parser.add_argument('--backup-dir',type=Path)
    args = parser.parse_args(argv)
    docker = Docker()
    listing = docker.request('GET','/containers/json?all=true')
    available = {name.lstrip('/'):row['Id'] for row in listing for name in row.get('Names',[])}
    names = sorted(name for name in available if is_project_container(name)) if args.all_project else list(dict.fromkeys(args.containers))
    if not names:
        raise MigrationError('未找到指定项目的 Neo4j 容器')
    plans = []
    for name in names:
        if name not in available:
            raise MigrationError(f'容器不存在：{name}；尚未修改任何容器')
        original = docker.request('GET','/containers/'+quote(available[name],safe='')+'/json?size=true')
        if 'neo4j' not in original['Config'].get('Image','').lower() and not environment(original).get('NEO4J_HOME'):
            raise MigrationError(f'{name} 未识别为 Neo4j；尚未修改任何容器')
        configs = read_configs(docker,original)
        change = needs_change(original,configs)
        payload = create_payload(original) if change else None
        if change:
            check_shared_data(original,listing)
            for config in configs:
                for mount in original.get('Mounts',[]):
                    target = mount['Destination'].rstrip('/')
                    if (config['path']==target or config['path'].startswith(target+'/')) and not mount.get('RW'):
                        raise MigrationError(f'{name} 的配置挂载只读；尚未修改任何容器')
        plans.append((original,configs,payload))
        print(json.dumps(dict(name=name,action='replace' if change else 'skip',
            running=bool(original.get('State',{}).get('Running')),
            resources={k:original['HostConfig'].get(k) for k in RESOURCE_DEFAULTS},
            memory_overrides=sorted(k for k in MEMORY_ENV if environment(original).get(k))),ensure_ascii=False),flush=True)
    if not args.apply:
        print('预览完成；使用 --apply 执行。')
        return 0
    base = args.backup_dir or ROOT/'data/neo4j-unlimit'/(datetime.now().strftime('%Y%m%d-%H%M%S')+'-'+uuid.uuid4().hex[:6])
    base.mkdir(parents=True,exist_ok=False,mode=0o700)
    report = []
    for original,configs,payload in plans:
        name = original['Name'].lstrip('/')
        if payload is None:
            report.append(dict(name=name,status='skipped'))
            continue
        folder = base/name
        folder.mkdir(mode=0o700)
        # Inspect and config archives can contain credentials: never print them.
        private = folder/'inspect.json'
        private.write_text(json.dumps(original,indent=2))
        private.chmod(0o600)
        for index,config in enumerate(configs):
            path = folder/f'config-{index}.tar'
            path.write_bytes(config['original'])
            path.chmod(0o600)
        (folder/'config-paths.json').write_text(json.dumps([c['path'] for c in configs]))
        backup = name+'-before-unlimit-'+datetime.now().strftime('%Y%m%d-%H%M%S')+'-'+uuid.uuid4().hex[:4]
        report.append(replace(docker,original,configs,payload,backup,folder))
        (base/'result.json').write_text(json.dumps(report,indent=2,ensure_ascii=False))
        print(f'已取消显式资源限制：{name}；原容器保留为 {backup}',flush=True)
    (base/'result.json').write_text(json.dumps(report,indent=2,ensure_ascii=False))
    print(f'处理完成：{base}/result.json')
    return 0


if __name__=='__main__':
    try:
        raise SystemExit(main())
    except (MigrationError,OSError,http.client.HTTPException) as exc:
        raise SystemExit(f'未完成：{exc}')
