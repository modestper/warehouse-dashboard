"""Verify volume preservation, resource removal, and recovery without Docker."""
import copy
import io
from pathlib import Path
import tarfile
import unittest
from unittest.mock import patch

from ops import unlimit_neo4j_containers as migration


def container(running=True):
    return {
        'Id':'old-id','Name':'/warehouse-million-1109','Image':'sha256:original','SizeRw':1024,
        'State':{'Running':running},
        'Config':{'Image':'neo4j:5.26.32','Env':['NEO4J_AUTH=neo4j/private',
            'NEO4J_HOME=/var/lib/neo4j','NEO4J_server_memory_heap_max__size=1g',
            'NEO4J_server_memory_pagecache_size=512m','OTHER=value'],
            'Cmd':['neo4j'],'Entrypoint':['tini','-g','--','/startup/docker-entrypoint.sh'],
            'Labels':{},'Volumes':{'/data':{},'/logs':{}}},
        'HostConfig':{'NetworkMode':'default','NanoCpus':2000000000,'CpuQuota':0,
            'CpuPeriod':0,'CpuShares':0,'CpusetCpus':'0-3','CpusetMems':'0',
            'Memory':3*1024**3,'MemorySwap':6*1024**3,'MemoryReservation':1024,
            'MemorySwappiness':20,'PidsLimit':1024,'Binds':None,'Mounts':None,
            'RestartPolicy':{'Name':'unless-stopped','MaximumRetryCount':0},
            'PortBindings':{'7474/tcp':[{'HostIp':'127.0.0.1','HostPort':'48474'}],
                            '7687/tcp':[{'HostIp':'127.0.0.1','HostPort':'48687'}]}},
        'Mounts':[{'Type':'volume','Name':'original-data','Source':'/volumes/data',
            'Destination':'/data','RW':True},
            {'Type':'volume','Name':'original-logs','Source':'/volumes/logs',
             'Destination':'/logs','RW':True}],
    }


def archive(text):
    buffer=io.BytesIO()
    with tarfile.open(fileobj=buffer,mode='w') as stream:
        member=tarfile.TarInfo('neo4j.conf')
        member.uid=7474
        member.gid=7474
        member.mode=0o640
        member.size=len(text.encode())
        stream.addfile(member,io.BytesIO(text.encode()))
    return buffer.getvalue()


def configs():
    raw=archive('server.memory.heap.max_size=1g\nserver.memory.pagecache.size=512m\nserver.bolt.enabled=true\n')
    cleaned,removed=migration.clean_archive(raw)
    return [dict(path='/var/lib/neo4j/conf/neo4j.conf',original=raw,cleaned=cleaned,removed=removed)]


class FakeDocker:
    def __init__(self,original,fail_start=False,mismatch_mounts=False):
        self.original=copy.deepcopy(original)
        self.calls=[]
        self.new=None
        self.fail_start=fail_start
        self.mismatch_mounts=mismatch_mounts

    def request(self,method,path,payload=None,**kwargs):
        self.calls.append((method,path,copy.deepcopy(payload)))
        if path=='/containers/old-id/stop?t=120':
            self.original['State']['Running']=False
        if path=='/containers/old-id/json':
            return copy.deepcopy(self.original)
        if path.startswith('/commit?'):
            return {'Id':'sha256:snapshot'}
        if path.startswith('/containers/create?'):
            self.new={'Id':'new-id','Config':copy.deepcopy(payload),'HostConfig':copy.deepcopy(payload['HostConfig']),
                      'Mounts':[] if self.mismatch_mounts else self.original['Mounts'],
                      'State':{'Running':False}}
            return {'Id':'new-id'}
        if path=='/containers/new-id/json':
            return copy.deepcopy(self.new)
        if path=='/containers/new-id/start':
            if self.fail_start:
                raise migration.DockerError(500,'port allocated')
            self.new['State']['Running']=True
        if path=='/containers/new-id/stop?t=120':
            self.new['State']['Running']=False
        if path=='/containers/old-id/start':
            self.original['State']['Running']=True
        return {}


class PayloadTests(unittest.TestCase):
    def test_resource_removal_preserves_data_auth_ports_entrypoint_and_original(self):
        original=container()
        before=copy.deepcopy(original)
        payload=migration.create_payload(original)
        self.assertEqual(original,before)
        host=payload['HostConfig']
        for key,value in migration.RESOURCE_DEFAULTS.items():
            if key in original['HostConfig']:
                self.assertEqual(host[key],value)
        self.assertEqual(host['PidsLimit'],1024)
        self.assertEqual(host['PortBindings'],before['HostConfig']['PortBindings'])
        self.assertEqual(host['RestartPolicy'],before['HostConfig']['RestartPolicy'])
        self.assertEqual(payload['Entrypoint'],before['Config']['Entrypoint'])
        env=dict(item.split('=',1) for item in payload['Env'])
        self.assertEqual(env['NEO4J_AUTH'],'neo4j/private')
        self.assertEqual(env['OTHER'],'value')
        self.assertEqual(env['NEO4J_server_memory_heap_max__size'],'')
        self.assertEqual(env['NEO4J_server_memory_pagecache_size'],'')
        self.assertEqual([m['Source'] for m in host['Mounts']],['original-data','original-logs'])
        self.assertTrue(all(m['VolumeOptions']['NoCopy'] for m in host['Mounts']))

    def test_preserves_bind_options_without_adding_duplicate_mounts(self):
        original=container()
        original['HostConfig']['Binds']=['/existing/data:/data:rw,Z']
        original['Mounts'][0]={'Type':'bind','Source':'/existing/data','Destination':'/data','RW':True}
        payload=migration.create_payload(original)
        self.assertEqual(payload['HostConfig']['Binds'],original['HostConfig']['Binds'])
        self.assertEqual([m['Target'] for m in payload['HostConfig']['Mounts']],['/logs'])

    def test_removes_only_known_config_overrides_and_preserves_file_metadata(self):
        raw=archive('# retained\nserver.memory.heap.max_size=1g\n'
            'dbms.memory.heap.initial_size=512m\nserver.memory.pagecache.size=512m\n'
            'dbms.memory.transaction.total.max=100m\nserver.bolt.enabled=true\n')
        cleaned,removed=migration.clean_archive(raw)
        self.assertEqual(len(removed),3)
        with tarfile.open(fileobj=io.BytesIO(cleaned)) as stream:
            member=stream.getmembers()[0]
            self.assertEqual((member.uid,member.gid,member.mode),(7474,7474,0o640))
            self.assertEqual(stream.extractfile(member).read().decode(),
                '# retained\ndbms.memory.transaction.total.max=100m\nserver.bolt.enabled=true\n')

    def test_default_image_pagecache_alone_does_not_cause_repeated_recreation(self):
        original=container()
        for key,value in migration.RESOURCE_DEFAULTS.items():
            original['HostConfig'][key]=value
        original['Config']['Env']=['NEO4J_HOME=/var/lib/neo4j']
        conf=[{'removed':{'server.memory.pagecache.size':'512M'}}]
        self.assertFalse(migration.needs_change(original,conf))
        original['Config']['Env'].append('NEO4J_server_memory_heap_max__size=1g')
        self.assertTrue(migration.needs_change(original,conf))

    def test_rejects_unpersisted_or_unsupported_setup_before_changes(self):
        examples=[]
        item=container(); item['Mounts']=[]; examples.append(item)
        item=container(); item['HostConfig']['ReadonlyRootfs']=True; examples.append(item)
        item=container(); item['HostConfig']['NetworkMode']='custom'; examples.append(item)
        item=container(); item['Config']['Labels']={'com.docker.compose.project':'managed'}; examples.append(item)
        item=container(); item['State']['Paused']=True; examples.append(item)
        item=container(); item['SizeRw']=513*1024**2; examples.append(item)
        item=container(); item['HostConfig']['PortBindings']['7687/tcp'][0]['HostPort']='0'; examples.append(item)
        item=container(); item['Config']['Env'].append('JAVA_TOOL_OPTIONS=-Xmx3g'); examples.append(item)
        for item in examples:
            with self.subTest(item=item),self.assertRaises(migration.MigrationError):
                migration.create_payload(item)
        with self.assertRaises(migration.MigrationError):
            migration.cleaned_config(b'server.jvm.additional=-XX:ActiveProcessorCount=2\n')

    def test_known_project_selection_excludes_backups_and_unrelated_databases(self):
        for name in ['neo4j','lade-query-neo4j','lade-query-neo4j-index','warehouse-million-1109','warehouse-run-copy-123']:
            self.assertTrue(migration.is_project_container(name))
        for name in ['other-neo4j','warehouse-run-copy-123-before-unlimit-123','neo4j-before-unlimit-123']:
            self.assertFalse(migration.is_project_container(name))

    def test_refuses_running_container_sharing_the_same_data(self):
        original=container()
        other=container()
        other.update(Id='other-id',State='running')
        with self.assertRaisesRegex(migration.MigrationError,'同一份 /data'):
            migration.check_shared_data(original,[other])
        other['State']='exited'
        migration.check_shared_data(original,[other])


class LifecycleTests(unittest.TestCase):
    def execute(self,original,**kwargs):
        docker=FakeDocker(original,**kwargs)
        return docker,migration.create_payload(original)

    def test_success_stops_before_snapshot_preserves_backup_and_volume_identity(self):
        original=container()
        docker,payload=self.execute(original)
        with patch.object(migration,'wait_ready') as ready:
            result=migration.replace(docker,original,configs(),payload,'backup-old',Path('/private'))
        self.assertEqual(result['status'],'updated')
        paths=[p for _,p,_ in docker.calls]
        self.assertLess(paths.index('/containers/old-id/stop?t=120'),next(i for i,p in enumerate(paths) if p.startswith('/commit?')))
        self.assertFalse(any(method=='DELETE' for method,_,_ in docker.calls))
        creation=next(body for _,path,body in docker.calls if path.startswith('/containers/create?'))
        self.assertEqual(creation['Image'],'sha256:snapshot')
        ready.assert_called_once()
        self.assertTrue(docker.new['State']['Running'])

    def test_previously_stopped_database_stays_stopped(self):
        original=container(False)
        docker,payload=self.execute(original)
        with patch.object(migration,'wait_ready') as ready:
            migration.replace(docker,original,configs(),payload,'backup-old',Path('/private'))
        ready.assert_not_called()
        self.assertFalse(any(path.endswith('/start') or '/stop?' in path for _,path,_ in docker.calls))

    def test_start_failure_restores_original_configuration_name_policy_and_running_state(self):
        original=container()
        conf=configs()
        docker,payload=self.execute(original,fail_start=True)
        with self.assertRaisesRegex(migration.MigrationError,'原容器已恢复'):
            migration.replace(docker,original,conf,payload,'backup-old',Path('/private'))
        deletes=[path for method,path,_ in docker.calls if method=='DELETE']
        self.assertEqual(deletes,['/containers/new-id?v=false&force=false'])
        restored=next(body for method,path,body in docker.calls if method=='PUT' and path.startswith('/containers/old-id/archive'))
        self.assertEqual(restored,conf[0]['original'])
        self.assertTrue(docker.original['State']['Running'])
        self.assertEqual(docker.calls[-1][1],'/containers/old-id/start')

    def test_mount_mismatch_is_rejected_before_config_write_or_start(self):
        original=container()
        docker,payload=self.execute(original,mismatch_mounts=True)
        with self.assertRaisesRegex(migration.MigrationError,'挂载不一致'):
            migration.replace(docker,original,configs(),payload,'backup-old',Path('/private'))
        self.assertFalse(any(path=='/containers/new-id/start' or method=='PUT' for method,path,_ in docker.calls))

    def test_readiness_failure_stops_new_database_before_restoring_original(self):
        original=container()
        docker,payload=self.execute(original)
        with patch.object(migration,'wait_ready',side_effect=migration.MigrationError('timeout')):
            with self.assertRaisesRegex(migration.MigrationError,'原容器已恢复'):
                migration.replace(docker,original,configs(),payload,'backup-old',Path('/private'))
        paths=[path for _,path,_ in docker.calls]
        self.assertLess(paths.index('/containers/new-id/stop?t=120'),paths.index('/containers/old-id/start'))


if __name__=='__main__':
    unittest.main()
