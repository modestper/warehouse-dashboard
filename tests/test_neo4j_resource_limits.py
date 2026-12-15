"""Behavioral tests: fake Docker/kernel only; never change a real service."""

import argparse
import contextlib
import copy
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from scripts import neo4j_resource_limits as limits


class MemoryStore:
    path = Path("/fake/embodied_neo4j.json")

    def __init__(self):
        self.state = {"version": limits.VERSION, "container": limits.TARGET}
        self.saves = []
        self.locks = 0

    def load(self):
        return copy.deepcopy(self.state)

    def save(self, state):
        self.state = copy.deepcopy(state)
        self.saves.append(copy.deepcopy(state))

    @contextlib.contextmanager
    def lock(self):
        self.locks += 1
        yield


class FakeSystem:
    """Kernel-facing boundary with independently observable mutation targets."""

    def __init__(self):
        self.calls = []
        self.mutations = []
        self.group = "/sys/fs/cgroup/system.slice/docker-test.scope"
        self.disk_node = "/sys/devices/pci/block/sda"
        self.info = {
            "Id": "container-id", "Name": "/embodied_neo4j",
            "State": {"Running": True, "Pid": 3456, "StartedAt": "2026-12-09T00:00:00Z"},
            "Mounts": [{"Type": "bind", "Source": limits.DATA_SOURCE, "Destination": "/data"}],
            "HostConfig": {"NetworkMode": "bridge", "Memory": 8 * 2**30, "CpuQuota": 200000,
                           "NanoCpus": 0, "CpuPeriod": 100000, "CpusetCpus": "2-5"},
            "NetworkSettings": {
                "Ports": {"7687/tcp": [{"HostIp": "127.0.0.1", "HostPort": "56687"}]},
                "Networks": {"bridge": {"IPAddress": "172.17.0.9"}},
            },
        }
        self.peers = []
        self.fs_type = "ext4"
        self.slaves = []
        self.child_groups = []
        self.qdiscs = {side: self.baseline() for side in limits.HANDLES}
        self.filters = {side: [] for side in limits.HANDLES}
        self.ios = {"8:0": dict.fromkeys(limits.IO_KEYS, "max"),
                    "259:0": dict.fromkeys(limits.IO_KEYS, "999")}
        self.fail_filter_once = False
        self.cg_inode = 500
        self.old_veth_present = True
        self.shared_namespace = False

    @staticmethod
    def baseline():
        return [{"kind": "noqueue", "handle": "0:", "root": True, "packets": 0}]

    def run(self, argv, *, json_output=False, timeout=20):
        argv = [str(x) for x in argv]
        self.calls.append(argv)
        if argv[:2] == ["docker", "inspect"]:
            names = argv[4:]
            rows = [self.info if name == limits.TARGET or name == self.info["Id"] else
                    next(x for x in self.peers if x["Id"] == name) for name in names]
            return "\n".join(json.dumps(x) for x in rows)
        if argv[:3] == ["docker", "ps", "-q"]:
            return "\n".join([self.info["Id"]] + [x["Id"] for x in self.peers])
        if argv[:3] == ["docker", "network", "inspect"]:
            return [{"Driver": "bridge", "Internal": False, "Containers": {
                self.info["Id"]: {"IPv4Address": "172.17.0.9/16"},
            }}]
        inside = argv[0] == "nsenter"
        cmd = argv[5:] if inside else argv
        if cmd[:2] == ["ip", "-j"] and cmd[2:4] == ["route", "get"]:
            return [{"dev": "docker0", "prefsrc": "172.17.0.1"}]
        if cmd[0] == "ip" and "link" in cmd:
            if inside:
                return [{"ifindex": 2, "ifname": "eth0", "link_index": 42,
                         "linkinfo": {"info_kind": "veth"}}]
            result = [{"ifindex": 6, "ifname": "docker0", "linkinfo": {"info_kind": "bridge"}}]
            if self.old_veth_present:
                result.append({"ifindex": 42, "ifname": "veth_target", "link_index": 2,
                               "master": "docker0", "linkinfo": {"info_kind": "veth"}})
            return result
        if cmd[0] == "ip" and "address" in cmd:
            return [{"ifindex": 2 if inside else 6,
                     "addr_info": [{"family": "inet", "local": "172.17.0.9" if inside else "172.17.0.1"},
                                   {"family": "inet", "local": "127.0.0.1"}]}]
        if argv[0] == "findmnt":
            return {"filesystems": [{"target": "/data", "source": "/dev/sda1",
                                      "fstype": self.fs_type, "maj:min": "8:1"}]}
        if cmd[0] == "ss":
            return ""
        if cmd[0] == "tc":
            side = "response" if inside else "request"
            if "show" in cmd:
                if "qdisc" in cmd:
                    return copy.deepcopy(self.qdiscs[side])
                if "filter" in cmd:
                    if not any(x["handle"] == limits.HANDLES[side][0] for x in self.qdiscs[side]):
                        raise AssertionError("tc must not query a nonexistent root parent")
                    return copy.deepcopy(self.filters[side])
            self.mutations.append(argv)
            root, leaf = limits.HANDLES[side]
            if cmd[1:3] == ["qdisc", "del"]:
                self.qdiscs[side] = self.baseline()
                self.filters[side] = []
            elif cmd[1] == "qdisc":
                if "prio" in cmd:
                    self.qdiscs[side] = [{"kind": "prio", "root": True, "handle": root,
                                         "options": {"bands": 2}}]
                else:
                    value = {"kind": "netem", "handle": leaf, "parent": root + "2",
                             "options": {"delay": cmd[cmd.index("delay") + 1],
                                         "rate": cmd[cmd.index("rate") + 1]}, "packets": 0}
                    existing = [x for x in self.qdiscs[side] if x["handle"] == leaf]
                    if cmd[2] == "change" and not existing:
                        raise limits.LimitError("no such qdisc")
                    self.qdiscs[side] = [x for x in self.qdiscs[side] if x["handle"] != leaf] + [value]
            elif cmd[1] == "filter":
                if self.fail_filter_once:
                    self.fail_filter_once = False
                    raise limits.LimitError("simulated unsupported flower")
                self.filters[side] = [{"kind": "flower", "options": cmd[3:]}]
            else:
                raise AssertionError(argv)
            return ""
        raise AssertionError(argv)

    def read(self, path):
        if path == self.group + "/io.max":
            return "\n".join(dev + " " + " ".join(f"{k}={v}" for k, v in fields.items())
                             for dev, fields in self.ios.items())
        if path == self.group + "/io.stat":
            return "8:0 rbytes=123 wbytes=456 rios=1 wios=2"
        if path.endswith("/cgroup"):
            return "0::" + self.group.removeprefix("/sys/fs/cgroup") + "\n"
        if path == self.group + "/cgroup.procs":
            return str(self.info["State"]["Pid"])
        if path == self.disk_node + "/dev":
            return "8:0\n"
        raise AssertionError(path)

    def write(self, path, value):
        self.mutations.append((path, value))
        if path != self.group + "/io.max":
            raise AssertionError(f"unexpected kernel write: {path}")
        device, *fields = value.split()
        self.ios.setdefault(device, dict.fromkeys(limits.IO_KEYS, "max"))
        for field in fields:
            key, val = field.split("=")
            self.ios[device][key] = val

    def inode(self, path):
        if path == "/proc/self/ns/net":
            return 10
        if path.endswith("/ns/net"):
            return 20 if self.shared_namespace or "/3456/" in path or "/4567/" in path else 30
        if path == self.group:
            return self.cg_inode
        raise limits.LimitError("not found")

    def exists(self, path):
        return path in (self.disk_node + "/sda1/dev", self.disk_node + "/sda1/partition",
                        self.disk_node + "/dev", self.group, self.group + "/io.max")

    def realpath(self, path):
        return self.disk_node + "/sda1" if path == "/sys/dev/block/8:1" else path

    def children(self, path):
        if path == self.disk_node + "/slaves":
            return self.slaves
        if path == self.group:
            return self.child_groups
        raise AssertionError(path)


def profile(request=100, response=100, rtt=20):
    return {"request_mbps": request, "response_mbps": response, "extra_rtt_ms": rtt}


class ResourceLimitsTest(unittest.TestCase):
    def setUp(self):
        self.sys = FakeSystem()
        self.store = MemoryStore()
        self.limiter = limits.Limiter(self.sys, self.store)
        self.base = self.limiter.discover.base()
        self.state = self.store.load()
        self.probe = patch.object(self.limiter, "probe", return_value={"path_confirmed": True}).start()
        self.addCleanup(patch.stopall)

    def apply_network(self, config=None):
        return self.limiter.network_set(self.state, self.base, config or profile())

    def test_discovery_proves_veth_peers_port_and_partition_queue(self):
        network = self.limiter.discover.network(self.base)
        disk = self.limiter.discover.disk(self.base)
        self.assertEqual(network["request"]["dev"], "veth_target")
        self.assertEqual(network["response"]["dev"], "eth0")
        self.assertEqual(network["response"]["pid"], 3456)
        self.assertEqual(disk["filesystem_device"], "8:1")
        self.assertEqual(disk["device"], "8:0")
        self.assertEqual(disk["cgroup"], self.sys.group)
        self.assertEqual(self.sys.mutations, [])

    def test_wrong_port_and_shared_namespace_fail_before_mutation(self):
        self.sys.info["NetworkSettings"]["Ports"]["7687/tcp"][0]["HostPort"] = "9999"
        self.base = self.limiter.discover.base()
        with self.assertRaisesRegex(limits.LimitError, "映射"):
            self.apply_network()
        self.sys.info["NetworkSettings"]["Ports"]["7687/tcp"][0]["HostPort"] = "56687"
        self.base = self.limiter.discover.base()
        peer = copy.deepcopy(self.sys.info)
        peer["Id"] = "peer-id"
        peer["State"]["Pid"] = 9999
        self.sys.peers = [peer]
        self.sys.shared_namespace = True
        with self.assertRaisesRegex(limits.LimitError, "共享"):
            self.apply_network()
        self.assertEqual(self.sys.mutations, [])

    def test_unknown_queue_is_never_overwritten_even_for_restore(self):
        self.sys.qdiscs["request"][0]["kind"] = "fq_codel"
        with self.assertRaisesRegex(limits.LimitError, "拒绝覆盖"):
            self.apply_network()
        self.assertEqual(self.sys.mutations, [])
        self.assertFalse(self.probe.called)

    def test_network_filters_and_mutations_stay_on_target_veths(self):
        original_resources = copy.deepcopy(self.sys.info["HostConfig"])
        result = self.apply_network()
        self.assertTrue(result["rules_configured"])
        self.assertEqual(result["per_direction_delay_ms"], 10)
        commands = self.sys.mutations
        self.assertEqual(len(commands), 6)
        for cmd in commands:
            self.assertEqual(cmd[cmd.index("dev") + 1],
                             "eth0" if cmd[0] == "nsenter" else "veth_target")
            self.assertNotIn("docker0", cmd)
            if "flower" in cmd:
                self.assertIn("7687", cmd)
                self.assertIn("172.17.0.9", cmd)
                self.assertIn("skip_hw", cmd)
        self.assertEqual(self.sys.info["HostConfig"], original_resources)
        self.assertFalse(any(cmd[:2] == ["docker", "update"] for cmd in self.sys.calls))

    def test_runtime_bandwidth_update_retains_delay_and_explicit_zero_disables_rate(self):
        self.apply_network()
        args = limits.build_parser().parse_args(["network", "set", "--mbps", "50"])
        updated = limits.merge_network(self.state["network"]["config"], args)
        self.limiter.network_set(self.state, self.base, updated)
        self.assertEqual(updated, profile(50, 50, 20))
        for side in limits.HANDLES:
            self.assertEqual(self.sys.qdiscs[side][-1]["options"],
                             {"delay": "10ms", "rate": "50000000bit"})
        updated["request_mbps"] = updated["response_mbps"] = 0
        self.limiter.network_set(self.state, self.base, updated)
        self.assertEqual(self.sys.qdiscs["request"][-1]["options"],
                         {"delay": "10ms", "rate": "0bit"})
        updated["extra_rtt_ms"] = 0
        self.limiter.network_set(self.state, self.base, updated)
        self.assertNotIn("network", self.state)
        self.assertTrue(all(limits.Limiter.clean_baseline(self.limiter.snapshot(
            self.limiter.discover.network(self.base)[side], side)) for side in limits.HANDLES))

    def test_asymmetric_rates_and_delay_only(self):
        args = limits.build_parser().parse_args(
            ["network", "set", "--request-mbps", "12.5", "--response-mbps", "50"])
        self.assertEqual(limits.merge_network(None, args), profile(12.5, 50, 0))
        self.apply_network(profile(0, 0, 20))
        self.assertEqual(self.sys.qdiscs["response"][-1]["options"]["rate"], "0bit")

    def test_external_filter_change_blocks_both_update_and_restore(self):
        self.apply_network()
        self.sys.filters["response"].append({"kind": "flower", "handle": "other"})
        count = len(self.sys.mutations)
        for action in (lambda: self.apply_network(profile(50, 50, 20)),
                       lambda: self.limiter.network_restore(self.state, self.base)):
            with self.assertRaisesRegex(limits.LimitError, "外部修改"):
                action()
        self.assertEqual(len(self.sys.mutations), count)

    def test_failed_fresh_network_install_rolls_back_owned_roots(self):
        self.sys.fail_filter_once = True
        with self.assertRaisesRegex(limits.LimitError, "已恢复"):
            self.apply_network()
        self.assertNotIn("network", self.state)
        self.assertEqual(self.sys.qdiscs["request"], self.sys.baseline())
        self.assertEqual(self.sys.qdiscs["response"], self.sys.baseline())

    def test_failed_path_probe_installs_nothing(self):
        self.probe.side_effect = limits.LimitError("path ambiguous")
        with self.assertRaisesRegex(limits.LimitError, "ambiguous"):
            self.apply_network()
        self.assertEqual(self.sys.mutations, [])
        self.assertEqual(self.store.saves, [])

    def test_dry_run_is_read_only_and_never_probes(self):
        result = self.limiter.network_set(self.state, self.base, profile(), dry_run=True)
        disk = self.limiter.disk_set(self.state, self.base, {"rbps": 50_000_000}, dry_run=True)
        self.assertTrue(result["dry_run"])
        self.assertEqual(disk["writes"], {"rbps": "50000000"})
        self.assertEqual(self.sys.mutations, [])
        self.assertEqual(self.store.saves, [])
        self.assertFalse(self.probe.called)

    def test_disk_fields_and_other_devices_are_independent(self):
        original_other = copy.deepcopy(self.sys.ios["259:0"])
        self.limiter.disk_set(self.state, self.base, {"rbps": 50_000_000, "wbps": 20_000_000})
        self.limiter.disk_set(self.state, self.base, {"riops": 2000, "wiops": 1000})
        self.limiter.disk_set(self.state, self.base, {"rbps": 25_000_000})
        self.assertEqual(self.sys.ios["8:0"], {
            "rbps": "25000000", "wbps": "20000000", "riops": "2000", "wiops": "1000"})
        self.limiter.disk_set(self.state, self.base, {"rbps": 0})
        self.assertEqual(self.sys.ios["8:0"]["rbps"], "max")
        self.assertEqual(self.sys.ios["8:0"]["wbps"], "20000000")
        self.limiter.disk_restore(self.state, self.base)
        self.assertEqual(self.sys.ios["8:0"], dict.fromkeys(limits.IO_KEYS, "max"))
        self.assertEqual(self.sys.ios["259:0"], original_other)
        self.assertNotIn("disk", self.state)
        self.assertTrue(all(path == self.sys.group + "/io.max" for path, _ in self.sys.mutations))

    def test_existing_unknown_disk_field_is_preserved_and_cannot_be_overwritten(self):
        self.sys.ios["8:0"]["wbps"] = "12345"
        self.limiter.disk_set(self.state, self.base, {"rbps": 1000})
        with self.assertRaisesRegex(limits.LimitError, "非本工具"):
            self.limiter.disk_set(self.state, self.base, {"wbps": 1000})
        self.limiter.disk_restore(self.state, self.base)
        self.assertEqual(self.sys.ios["8:0"]["wbps"], "12345")

    def test_external_disk_change_and_partial_transactions_fail_closed(self):
        self.limiter.disk_set(self.state, self.base, {"rbps": 1000})
        self.sys.ios["8:0"]["rbps"] = "2000"
        count = len(self.sys.mutations)
        with self.assertRaisesRegex(limits.LimitError, "其他程序"):
            self.limiter.disk_restore(self.state, self.base)
        self.sys.ios["8:0"]["rbps"] = "1000"
        self.state["disk"]["phase"] = "pending"
        with self.assertRaisesRegex(limits.LimitError, "事务未完成"):
            self.limiter.disk_set(self.state, self.base, {"rbps": 2000})
        self.assertEqual(len(self.sys.mutations), count)

    def test_disk_and_network_restore_do_not_touch_each_other(self):
        self.apply_network()
        self.limiter.disk_set(self.state, self.base, {"rbps": 1000})
        self.limiter.network_restore(self.state, self.base)
        self.assertEqual(self.sys.ios["8:0"]["rbps"], "1000")
        self.apply_network(profile(50, 50, 0))
        snapshot = copy.deepcopy(self.sys.qdiscs)
        self.limiter.disk_restore(self.state, self.base)
        self.assertEqual(self.sys.qdiscs, snapshot)

    def test_unsupported_disk_stack_and_filesystem_do_not_write(self):
        self.sys.fs_type = "nfs"
        with self.assertRaisesRegex(limits.LimitError, "文件系统"):
            self.limiter.disk_set(self.state, self.base, {"rbps": 1000})
        self.sys.fs_type = "ext4"
        self.sys.slaves = [Path("/fake/slave")]
        with self.assertRaisesRegex(limits.LimitError, "设备栈"):
            self.limiter.disk_set(self.state, self.base, {"rbps": 1000})
        self.assertEqual(self.sys.mutations, [])

    def test_restart_requires_explicit_reapply_and_preserves_old_live_objects(self):
        self.apply_network()
        new_base = copy.deepcopy(self.base)
        new_base["started_at"] = "new-start-time"
        count = len(self.sys.mutations)
        with self.assertRaisesRegex(limits.LimitError, "reapply"):
            self.limiter.network_set(self.state, new_base, profile())
        with self.assertRaisesRegex(limits.LimitError, "旧 veth"):
            self.limiter.network_set(self.state, new_base, profile(), reapply=True)
        self.assertEqual(len(self.sys.mutations), count)

    def test_disappeared_old_path_reapplies_to_new_discovered_veth(self):
        self.apply_network()
        old = copy.deepcopy(self.state["network"])
        new_base = copy.deepcopy(self.base)
        new_base["started_at"] = "new-start-time"
        network = self.limiter.discover.network(self.base)
        network["generation"] = self.limiter.discover.generation(new_base)
        network["request"].update(dev="veth_new", ifindex=43)
        self.sys.qdiscs = {side: self.sys.baseline() for side in limits.HANDLES}
        self.sys.filters = {side: [] for side in limits.HANDLES}
        self.sys.old_veth_present = False
        with patch.object(self.limiter.discover, "network", return_value=network), \
                patch.object(self.limiter.discover, "base", return_value=new_base):
            self.limiter.network_set(self.state, new_base, old["config"], reapply=True)
        self.assertEqual(self.state["network"]["binding"]["request"]["dev"], "veth_new")

    def test_cgroup_identity_change_without_restart_requires_reapply(self):
        self.limiter.disk_set(self.state, self.base, {"rbps": 1000})
        self.sys.cg_inode += 1
        with self.assertRaisesRegex(limits.LimitError, "reapply"):
            self.limiter.disk_set(self.state, self.base, {"rbps": 2000})

    def test_disk_reapply_after_restart_handles_surviving_or_new_cgroup(self):
        self.limiter.disk_set(self.state, self.base, {"rbps": 1000})
        self.sys.info["State"]["StartedAt"] = "second-start"
        second_base = self.limiter.discover.base()
        self.limiter.disk_set(self.state, second_base, {"rbps": 1000}, reapply=True)
        self.assertEqual(self.state["disk"]["binding"]["generation"]["started_at"], "second-start")
        self.sys.info["State"]["StartedAt"] = "third-start"
        self.sys.group = "/sys/fs/cgroup/system.slice/docker-new.scope"
        self.sys.cg_inode = 501
        self.sys.ios["8:0"] = dict.fromkeys(limits.IO_KEYS, "max")
        third_base = self.limiter.discover.base()
        self.limiter.disk_set(self.state, third_base, {"rbps": 1000}, reapply=True)
        self.assertEqual(self.sys.ios["8:0"]["rbps"], "1000")
        self.assertEqual(self.state["disk"]["binding"]["cgroup"], self.sys.group)
        self.limiter.disk_restore(self.state, third_base)
        self.assertEqual(self.sys.ios["8:0"]["rbps"], "max")

    def test_network_endpoint_change_between_plan_and_apply_installs_nothing(self):
        network = self.limiter.discover.network(self.base)
        switched = copy.deepcopy(network)
        switched["request"]["ifindex"] = 999
        with patch.object(self.limiter.discover, "network", side_effect=[network, switched]):
            with self.assertRaisesRegex(limits.LimitError, "网络端点发生变化"):
                self.apply_network()
        self.assertEqual(self.sys.mutations, [])
        self.assertEqual(self.store.saves, [])

    def test_disk_controller_unavailable_is_explicit(self):
        exists = self.sys.exists
        with patch.object(self.sys, "exists", side_effect=lambda p: False if p.endswith("/io.max") else exists(p)):
            with self.assertRaisesRegex(limits.LimitError, "io.max 不存在"):
                self.limiter.disk_set(self.state, self.base, {"rbps": 1000})
        self.assertEqual(self.sys.mutations, [])

    def test_renamed_old_veth_is_not_treated_as_gone(self):
        self.apply_network()
        original = self.sys.run

        def renamed(argv, **kwargs):
            if argv == ["ip", "-j", "link", "show"]:
                return [{"ifindex": 42, "ifname": "renamed_old_veth"}]
            return original(argv, **kwargs)

        with patch.object(self.sys, "run", side_effect=renamed):
            self.assertFalse(self.limiter.old_network_gone(self.state["network"]))

    def test_status_is_read_only_and_keeps_binding_when_conflict_exists(self):
        self.apply_network()
        self.sys.filters["request"].append({"unknown": True})
        before = len(self.sys.mutations)
        result = self.limiter.status(self.state, self.base)
        self.assertTrue(result["network"]["conflict"])
        self.assertEqual(result["network"]["binding"]["request"]["dev"], "veth_target")
        self.assertFalse(result["modifications_performed"])
        self.assertEqual(len(self.sys.mutations), before)

    def test_cli_defaults_to_readonly_status_and_dry_run_never_locks(self):
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(limits.main([], system=self.sys, store=self.store, limiter=self.limiter), 0)
            self.assertEqual(limits.main(["--dry-run", "network", "set", "--mbps", "50"],
                                         system=self.sys, store=self.store, limiter=self.limiter), 0)
        self.assertEqual(self.store.locks, 0)
        self.assertEqual(self.sys.mutations, [])

    def test_dry_run_cannot_accidentally_send_an_active_probe(self):
        with contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit) as caught:
                limits.main(["--dry-run", "probe"], system=self.sys, store=self.store, limiter=self.limiter)
        self.assertEqual(caught.exception.code, 2)
        self.assertFalse(self.probe.called)


class UnitsAndProbeTest(unittest.TestCase):
    def test_units_are_decimal_and_invalid_numbers_rejected(self):
        self.assertEqual(limits.scaled(100, 1_000_000), 100_000_000)
        self.assertEqual(limits.scaled(12.5, 1_000_000), 12_500_000)
        for value in ("nan", "inf", "-1"):
            with self.assertRaises(argparse.ArgumentTypeError):
                limits.number(value)
        with self.assertRaises(limits.LimitError):
            limits.scaled(0.0000001, 1_000_000)
        self.assertEqual(limits.endpoint("[::ffff:172.17.0.1]:54321"), ("172.17.0.1", 54321))

    def test_stats_change_is_not_a_rule_conflict(self):
        a = {"kind": "netem", "options": {"rate": 100}, "packets": 1, "refcnt": 2}
        b = {**a, "packets": 30, "refcnt": 3}
        self.assertEqual(limits.fingerprint(a), limits.fingerprint(b))
        b["options"] = {"rate": 50}
        self.assertNotEqual(limits.fingerprint(a), limits.fingerprint(b))
        self.assertNotEqual(limits.fingerprint({"priomap": [0, 1]}),
                            limits.fingerprint({"priomap": [1, 0]}))

    def test_bolt_probe_proves_backend_connection_and_observes_queue_counters(self):
        system = FakeSystem()
        limiter = limits.Limiter(system, MemoryStore())
        base = limiter.discover.base()
        network = limiter.discover.network(base)
        pair = (("172.17.0.9", 7687), ("172.17.0.1", 54321))

        class FakeSocket:
            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def settimeout(self, value):
                pass

            def getsockname(self):
                return ("127.0.0.1", 45678)

            def sendall(self, value):
                self.sent = value

            def recv(self, count):
                return b"\x00\x00\x08\x05"[:count]

        sock = FakeSocket()
        snaps = []
        for count in (0, 0, 4, 5):
            snaps.append({"qdiscs": [{"handle": "7a11:" if len(snaps) % 2 == 0 else "7a21:",
                                      "packets": count}]})
        with patch.object(limiter, "connections", side_effect=[set(), {pair}]), \
                patch.object(limiter, "snapshot", side_effect=snaps), \
                patch.object(limits.socket, "create_connection", return_value=sock):
            result = limiter.probe(base, network, owned={"applied": {}})
        self.assertTrue(result["path_confirmed"])
        self.assertTrue(result["traffic_hit_both_queues"])
        self.assertEqual(result["managed_queue_packet_deltas"], {"request": 4, "response": 5})
        self.assertEqual(len(sock.sent), 20)
        self.assertEqual(sock.sent[:4], bytes.fromhex("6060b017"))

    def test_simultaneous_new_backend_connections_are_ambiguous(self):
        system = FakeSystem()
        limiter = limits.Limiter(system, MemoryStore())
        base = limiter.discover.base()
        network = limiter.discover.network(base)
        pairs = {(("172.17.0.9", 7687), ("172.17.0.1", port)) for port in (1234, 5678)}
        with patch.object(limiter, "connections", side_effect=[set(), pairs]), \
                patch.object(limits.socket, "create_connection") as connection:
            with self.assertRaisesRegex(limits.LimitError, "未唯一对应"):
                limiter.probe(base, network)
            connection.return_value.__enter__.return_value.sendall.assert_not_called()

    def test_store_status_does_not_create_files_and_rejects_unknown_permissions(self):
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp) / "new"
            store = limits.Store(directory)
            self.assertEqual(store.load()["container"], limits.TARGET)
            self.assertFalse(directory.exists())
            with store.lock():
                store.save({"version": limits.VERSION, "container": limits.TARGET})
            self.assertEqual(store.path.stat().st_mode & 0o777, 0o600)
            self.assertEqual(directory.stat().st_mode & 0o777, 0o700)
            store.path.chmod(0o644)
            with self.assertRaisesRegex(limits.LimitError, "不安全"):
                store.load()


if __name__ == "__main__":
    unittest.main()
