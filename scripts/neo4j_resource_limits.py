"""Scoped, opt-in network and block-I/O controls for a warehouse test container.

status and --dry-run never install traffic-control rules or write cgroup limits.
Only explicit network/disk set, restore, or reapply perform such writes.
"""

from __future__ import annotations

import argparse
import contextlib
import copy
from decimal import Decimal, InvalidOperation
import fcntl
import hashlib
import ipaddress
import json
import os
import posixpath
from pathlib import Path
import re
import socket
import stat
import struct
import subprocess
import sys
import tempfile
import time


SOURCE = "warehouse-million-1109"
STATE_DIR = "/var/lib/warehouse-neo4j-limits"
VERSION = 1
IO_KEYS = ("rbps", "wbps", "riops", "wiops")
HANDLES = {"request": ("7a10:", "7a11:"), "response": ("7a20:", "7a21:")}
VOLATILE = {
    "stats", "stats2", "xstats", "bytes", "packets", "drops", "overlimits",
    "requeues", "backlog", "qlen", "refcnt", "lastuse", "used", "firstused",
    "installed", "in_hw_count", "used_hw_stats",
}
INSPECT_FORMAT = (
    '{"Id":{{json .Id}},"Name":{{json .Name}},'
    '"State":{"Running":{{json .State.Running}},"Pid":{{json .State.Pid}},'
    '"StartedAt":{{json .State.StartedAt}}},'
    '"Mounts":{{json .Mounts}},"NetworkSettings":{{json .NetworkSettings}},'
    '"HostConfig":{"NetworkMode":{{json .HostConfig.NetworkMode}},'
    '"Memory":{{json .HostConfig.Memory}},"MemorySwap":{{json .HostConfig.MemorySwap}},'
    '"NanoCpus":{{json .HostConfig.NanoCpus}},"CpuQuota":{{json .HostConfig.CpuQuota}},'
    '"CpuPeriod":{{json .HostConfig.CpuPeriod}},"CpusetCpus":{{json .HostConfig.CpusetCpus}}}}'
)


class LimitError(RuntimeError):
    pass


class System:
    def run(self, argv, *, json_output=False, timeout=20):
        try:
            result = subprocess.run(
                [str(x) for x in argv], capture_output=True, text=True,
                check=False, timeout=timeout,
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise LimitError(f"无法执行 {argv[0]}：{exc}") from exc
        if result.returncode:
            raise LimitError(
                f"命令失败：{' '.join(str(x) for x in argv)}\n"
                f"{result.stderr.strip()[:2000]}"
            )
        if json_output:
            try:
                return json.loads(result.stdout)
            except ValueError as exc:
                raise LimitError(f"{argv[0]} 未返回有效 JSON") from exc
        return result.stdout.strip()

    def read(self, path):
        try:
            return Path(path).read_text()
        except OSError as exc:
            raise LimitError(f"无法读取 {path}：{exc}") from exc

    def write(self, path, value):
        # Only callers with an already verified cgroup/device use this.
        try:
            with open(path, "w") as handle:
                handle.write(value + "\n")
        except OSError as exc:
            raise LimitError(f"无法写入 {path}：{exc}") from exc

    def inode(self, path):
        try:
            return os.stat(path).st_ino
        except OSError as exc:
            raise LimitError(f"无法核对 {path} 的身份：{exc}") from exc

    def exists(self, path):
        return Path(path).exists()

    def realpath(self, path):
        return os.path.realpath(path)

    def children(self, path):
        try:
            return list(Path(path).iterdir())
        except OSError as exc:
            raise LimitError(f"无法检查 {path}：{exc}") from exc

    def network_namespace_inodes(self):
        """Read-only conservative check, used only when retiring old objects."""
        found = set()
        try:
            for process in Path("/proc").iterdir():
                if not process.name.isdigit():
                    continue
                try:
                    found.add((process / "ns/net").stat().st_ino)
                    for fd in (process / "fd").iterdir():
                        try:
                            link = os.readlink(fd)
                            match = re.fullmatch(r"net:\[(\d+)\]", link)
                            if match:
                                found.add(int(match[1]))
                        except FileNotFoundError:
                            continue
                except (FileNotFoundError, ProcessLookupError):
                    continue
            for directory in (Path("/run/netns"), Path("/run/docker/netns")):
                if directory.exists():
                    found.update(p.stat().st_ino for p in directory.iterdir())
        except OSError as exc:
            raise LimitError(f"无法排除旧 netns 仍被持有，拒绝遗忘旧规则：{exc}") from exc
        return found


def number(value):
    try:
        parsed = Decimal(str(value))
    except InvalidOperation as exc:
        raise argparse.ArgumentTypeError("参数必须是非负有限数值") from exc
    if not parsed.is_finite() or parsed < 0 or parsed > Decimal("1000000"):
        raise argparse.ArgumentTypeError("参数必须在 0 到 1000000 之间")
    return float(parsed)


def iops_number(value):
    if not str(value).isdigit():
        raise argparse.ArgumentTypeError("IOPS 必须是非负整数")
    parsed = int(value)
    if parsed > 10**9:
        raise argparse.ArgumentTypeError("IOPS 参数过大")
    return parsed


def scaled(value, multiplier):
    result = Decimal(str(value)) * multiplier
    if result != result.to_integral_value() or (value > 0 and result < 1):
        raise LimitError("参数换算后必须至少为 1，且为整数 bit/s 或 byte/s")
    return int(result)


def normalized(value):
    if isinstance(value, dict):
        return {k: normalized(v) for k, v in value.items() if k not in VOLATILE}
    if isinstance(value, list):
        # Order is meaningful for arrays such as prio's priomap.
        return [normalized(v) for v in value]
    return value


def fingerprint(snapshot):
    return hashlib.sha256(
        json.dumps(normalized(snapshot), sort_keys=True).encode()
    ).hexdigest()


def parse_io(text):
    result = {}
    for line in text.splitlines():
        words = line.split()
        if not words:
            continue
        values = dict.fromkeys(IO_KEYS, "max")
        for word in words[1:]:
            key, value = word.split("=", 1)
            if key in IO_KEYS:
                if value != "max" and (not value.isdigit() or int(value) < 1):
                    raise LimitError("io.max 包含无法解析的值")
                values[key] = value
        result[words[0]] = values
    return result


def endpoint(value):
    addr, port = value.rsplit(":", 1)
    addr = addr.strip("[]")
    address = ipaddress.ip_address(addr)
    if isinstance(address, ipaddress.IPv6Address) and address.ipv4_mapped:
        address = address.ipv4_mapped
    return str(address), int(port)


def merge_network(old, args):
    config = copy.deepcopy(old or {"request_mbps": 0.0, "response_mbps": 0.0, "extra_rtt_ms": 0.0})
    if args.mbps is not None:
        config["request_mbps"] = config["response_mbps"] = args.mbps
    for side in ("request", "response"):
        value = getattr(args, f"{side}_mbps")
        if value is not None:
            config[f"{side}_mbps"] = value
    if args.extra_rtt_ms is not None:
        if args.extra_rtt_ms > 10000:
            raise LimitError("额外 RTT 最大支持 10000ms；较大延迟还需增加 --probe-timeout")
        config["extra_rtt_ms"] = args.extra_rtt_ms
    for side in ("request", "response"):
        scaled(config[f"{side}_mbps"], 1_000_000)
    return config


class Store:
    def __init__(self, directory, container_id):
        if not re.fullmatch(r"[0-9a-f]{64}", container_id):
            raise LimitError("状态文件需要完整 Docker 容器 ID")
        self.container_id = container_id
        self.directory = Path(directory)
        self.path = self.directory / f"{container_id}.json"

    def check(self, path, directory=False):
        try:
            entry = path.lstat()
        except FileNotFoundError:
            return
        expected = stat.S_ISDIR if directory else stat.S_ISREG
        if not expected(entry.st_mode) or entry.st_uid != os.geteuid() or entry.st_mode & 0o077:
            raise LimitError(f"拒绝不安全的状态路径（须当前用户独占、无符号链接）：{path}")

    def load(self):
        self.check(self.directory, True)
        self.check(self.path)
        try:
            state = json.loads(self.path.read_text())
        except FileNotFoundError:
            return {"version": VERSION, "container_id": self.container_id, "history": []}
        except (ValueError, OSError) as exc:
            raise LimitError(f"状态文件不可读取或已损坏：{exc}") from exc
        if not isinstance(state, dict) or state.get("version") != VERSION or state.get("container_id") != self.container_id:
            raise LimitError("状态版本或容器不匹配")
        for component in ("network", "disk"):
            if component in state and state[component].get("binding", {}).get("generation", {}).get("id") != self.container_id:
                raise LimitError("组件记录来自其他容器，拒绝复用状态")
        return state

    @contextlib.contextmanager
    def lock(self):
        self.directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.check(self.directory, True)
        fd = os.open(self.directory / f"{self.container_id}.lock", os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        try:
            info = os.fstat(fd)
            if info.st_uid != os.geteuid() or info.st_mode & 0o077:
                raise LimitError("状态锁权限不安全")
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise LimitError("已有另一个限速操作正在进行") from exc
            yield
        finally:
            os.close(fd)

    def save(self, state):
        self.check(self.directory, True)
        self.check(self.path)
        fd, name = tempfile.mkstemp(prefix=".state-", dir=self.directory)
        try:
            with os.fdopen(fd, "w") as handle:
                os.fchmod(handle.fileno(), 0o600)
                json.dump(state, handle, ensure_ascii=False, indent=2)
                handle.write("\n")
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(name, self.path)
        finally:
            if os.path.exists(name):
                os.unlink(name)


class Discovery:
    def __init__(self, system, container, host_bolt_port=None, bolt_port=7687):
        self.sys = system
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", container):
            raise LimitError("--container 必须是容器名称或 ID")
        self.container = container
        self.host_bolt_port = host_bolt_port
        self.bolt_port = bolt_port

    def inspect(self, *names):
        text = self.sys.run(["docker", "inspect", "--format", INSPECT_FORMAT, *names])
        try:
            return [json.loads(line) for line in text.splitlines() if line.strip()]
        except ValueError as exc:
            raise LimitError("Docker inspect 返回格式无法解析") from exc

    def base(self):
        if self.container == SOURCE:
            raise LimitError("拒绝以源容器 warehouse-million-1109 为目标")
        rows = self.inspect(self.container, SOURCE)
        if len(rows) != 2:
            raise LimitError("无法唯一确认目标容器")
        info, source = rows
        if info["Id"] == source["Id"] or info.get("Name") == f"/{SOURCE}":
            raise LimitError("拒绝以源容器 warehouse-million-1109 为目标（包括 ID/别名）")
        if not info["State"]["Running"]:
            raise LimitError("目标必须已在运行；工具不会代为启动它")
        pid = int(info["State"]["Pid"])
        if pid <= 0:
            raise LimitError("容器 PID 无效")
        storage = self.independent_storage(info, source)
        return {
            "id": info["Id"], "pid": pid, "started_at": info["State"]["StartedAt"],
            "netns": self.sys.inode(f"/proc/{pid}/ns/net"), "info": info,
            "source_id": source["Id"], "storage": storage,
        }

    def data_mount(self, info):
        mounts = info.get("Mounts", [])
        data = [m for m in mounts if m.get("Destination") == "/data"]
        if len(data) != 1 or data[0].get("Type") not in ("bind", "volume"):
            raise LimitError("/data 须为唯一的独立 bind mount 或 volume，不能使用容器写层/tmpfs")
        if any(m.get("Destination", "").startswith("/data/") for m in mounts):
            raise LimitError("/data 内存在嵌套挂载，无法确认完整的数据存储范围")
        return data[0]

    def storage_key(self, mount, require_local=False):
        source = self.sys.realpath(mount["Source"])
        rows = self.sys.run(["findmnt", "-J", "-T", source, "-o", "TARGET,FSROOT,MAJ:MIN,FSTYPE"], json_output=True).get("filesystems", [])
        if len(rows) != 1 or not rows[0].get("fsroot") or not rows[0].get("maj:min"):
            raise LimitError("findmnt 无法确定数据目录的真实文件系统根，不能排除 bind 别名")
        fs = rows[0]
        if require_local and fs.get("fstype") not in ("ext4", "xfs"):
            raise LimitError("数据挂载不是本地 ext4/xfs，无法排除远程/多设备存储别名；拒绝确认存储隔离")
        rel = os.path.relpath(source, fs["target"])
        if rel == ".." or rel.startswith("../"):
            raise LimitError("数据目录与文件系统挂载点不一致")
        return {"source": source, "device": fs["maj:min"],
                "root": posixpath.normpath(posixpath.join(fs["fsroot"], rel)),
                "inode": self.sys.inode(source), "volume": mount.get("Name") if mount["Type"] == "volume" else None}

    @staticmethod
    def overlaps(a, b):
        def related(x, y):
            return x == y or x.startswith(y.rstrip("/") + "/") or y.startswith(x.rstrip("/") + "/")
        return (bool(a["volume"] and a["volume"] == b["volume"])
                or related(a["source"], b["source"])
                or (a["device"] == b["device"] and
                    (a["inode"] == b["inode"] or related(a["root"], b["root"]))))

    def independent_storage(self, target, source):
        target_data = self.storage_key(self.data_mount(target), require_local=True)
        source_data = self.storage_key(self.data_mount(source), require_local=True)
        # Also reject aliases to source data mounted as /logs (or vice versa).
        for info, protected in ((target, source_data), (source, target_data)):
            for mount in info.get("Mounts", []):
                if mount.get("Type") in ("bind", "volume") and self.overlaps(self.storage_key(mount), protected):
                    raise LimitError("目标与源容器共享/重叠数据目录或 volume，拒绝应用")
        return {"target": target_data, "source": source_data, "independent": True}

    def peers(self, base):
        ids = self.sys.run(["docker", "ps", "-q"]).split()
        if not ids or base["id"] not in ids and not any(base["id"].startswith(x) for x in ids):
            raise LimitError("运行中容器列表与目标状态不一致")
        return self.inspect(*ids)

    @staticmethod
    def generation(base):
        return {k: base[k] for k in ("id", "pid", "started_at", "netns")}

    def net_cmd(self, base, *argv, json_output=False):
        return self.sys.run(
            ["nsenter", "--target", str(base["pid"]), "--net", "--", *argv],
            json_output=json_output,
        )

    def network(self, base):
        info = base["info"]
        mode = info["HostConfig"]["NetworkMode"]
        if mode in ("host", "none") or mode.startswith("container:"):
            raise LimitError("不支持 host/none/共享容器网络模式")
        if base["netns"] == self.sys.inode("/proc/self/ns/net"):
            raise LimitError("目标与工具共享网络命名空间，无法保证隔离")
        bindings = info["NetworkSettings"].get("Ports", {}).get(f"{self.bolt_port}/tcp") or []
        candidates = {(x.get("HostIp") if x.get("HostIp") not in ("", "0.0.0.0") else "127.0.0.1", int(x["HostPort"]))
                      for x in bindings if ":" not in x.get("HostIp", "")}
        if self.host_bolt_port is not None:
            candidates = {x for x in candidates if x[1] == self.host_bolt_port}
        # Prefer loopback for duplicate bindings of the same host port.
        candidates = {x for x in candidates if x[0] == "127.0.0.1" or ("127.0.0.1", x[1]) not in candidates}
        if len(candidates) != 1:
            raise LimitError("本机 Bolt 端口映射不存在或存在歧义；请用 --host-bolt-port 显式指定")
        host_ip, host_port = next(iter(candidates))
        networks = info["NetworkSettings"].get("Networks") or {}
        if len(networks) != 1:
            raise LimitError("当前仅支持一个独立 bridge 端点；多网络路径存在歧义")
        name, attachment = next(iter(networks.items()))
        net = self.sys.run(["docker", "network", "inspect", name], json_output=True)[0]
        if net.get("Driver") != "bridge" or net.get("Internal"):
            raise LimitError("只支持可确认路由的 Docker bridge 网络")
        if net.get("EnableIPv6") or attachment.get("GlobalIPv6Address"):
            raise LimitError("当前仅支持 IPv4 容器端点；IPv6 路径无法保证全部 Bolt 通信均受限")
        ip = str(ipaddress.IPv4Address(attachment["IPAddress"]))
        members = net.get("Containers") or {}
        own = members.get(base["id"])
        if own is None or own.get("IPv4Address", "").split("/")[0] != ip:
            raise LimitError("Docker 网络端点归属不匹配")
        for peer_id, peer in members.items():
            if peer_id != base["id"] and peer.get("IPv4Address", "").split("/")[0] == ip:
                raise LimitError("发现重复容器 IP")
        for peer in self.peers(base):
            if peer["Id"] != base["id"] and self.sys.inode(f"/proc/{peer['State']['Pid']}/ns/net") == base["netns"]:
                raise LimitError("另一个容器共享目标网络命名空间，拒绝设置")

        inside = self.net_cmd(base, "ip", "-d", "-j", "link", "show", json_output=True)
        addresses = self.net_cmd(base, "ip", "-j", "address", "show", json_output=True)
        if any(a.get("family") == "inet6" and a.get("scope") == "global"
               for row in addresses for a in row.get("addr_info", [])):
            raise LimitError("容器存在全局 IPv6 地址，无法保证 IPv4 规则覆盖全部 Bolt 客户端")
        matching = [
            row for row in addresses
            if any(x.get("local") == ip for x in row.get("addr_info", []))
        ]
        if len(matching) != 1:
            raise LimitError("无法唯一定位容器 IPv4 接口")
        inner = next((x for x in inside if x["ifindex"] == matching[0]["ifindex"]), None)
        if not inner or inner.get("linkinfo", {}).get("info_kind") != "veth":
            raise LimitError("容器端点不是可确认的 veth")
        host_links = self.sys.run(["ip", "-d", "-j", "link", "show"], json_output=True)
        host = next((x for x in host_links if x["ifindex"] == inner.get("link_index")), None)
        if (
            not host or host.get("linkinfo", {}).get("info_kind") != "veth"
            or host.get("link_index") != inner["ifindex"] or not host.get("master")
        ):
            raise LimitError("无法确认宿主与容器接口互为 veth peer")
        bridge = next((x for x in host_links if x.get("ifname") == host["master"] or x["ifindex"] == host["master"]), None)
        if not bridge or bridge.get("linkinfo", {}).get("info_kind") != "bridge":
            raise LimitError("宿主 veth 未连接已确认的 bridge")
        route = self.sys.run(["ip", "-j", "route", "get", ip], json_output=True)
        if len(route) != 1 or route[0].get("dev") != bridge["ifname"]:
            raise LimitError("宿主到容器 IP 的路由未经过该专属 veth 所在网桥")
        host_addresses = self.sys.run(["ip", "-j", "address", "show"], json_output=True)
        source_ips = {
            x["local"] for row in host_addresses for x in row.get("addr_info", [])
            if x.get("family") == "inet"
        }
        if host_ip not in source_ips:
            raise LimitError("发布地址不是当前宿主地址；请在真实 Docker 宿主执行")
        return {
            "generation": self.generation(base), "ip": ip, "port": self.bolt_port,
            "published": f"{host_ip}:{host_port}", "host_ip": host_ip, "host_port": host_port, "network": name,
            "bridge": bridge["ifname"], "host_sources": sorted(source_ips),
            "request": {"dev": host["ifname"], "ifindex": host["ifindex"], "pid": None},
            "response": {"dev": inner["ifname"], "ifindex": inner["ifindex"], "pid": base["pid"]},
            "scope": "仅目标容器的 IPv4 Bolt TCP；所有 Bolt 客户端共享每方向限额",
        }

    def cgroup(self, pid):
        rows = [x.split(":", 2) for x in self.sys.read(f"/proc/{pid}/cgroup").splitlines()]
        paths = [x[2] for x in rows if x[:2] == ["0", ""]]
        if len(paths) != 1:
            raise LimitError("未发现 cgroup v2 统一层级，当前版本不支持 cgroup v1")
        root = "/sys/fs/cgroup"
        path = self.sys.realpath(root + "/" + paths[0].lstrip("/"))
        if path == root or not path.startswith(root + "/"):
            raise LimitError("目标 cgroup 不独立或路径位于宿主根组")
        members = self.sys.read(path + "/cgroup.procs").split()
        if str(pid) not in members:
            raise LimitError("cgroup.procs 不包含容器 init PID；请在真实 Docker 宿主运行")
        return path

    def disk(self, base):
        source = self.data_mount(base["info"])["Source"]
        found = self.sys.run(
            ["findmnt", "-J", "-T", source, "-o", "TARGET,SOURCE,FSTYPE,MAJ:MIN"],
            json_output=True,
        ).get("filesystems", [])
        if len(found) != 1 or found[0].get("fstype") not in ("ext4", "xfs"):
            raise LimitError("仅自动支持单设备 ext4/xfs；网络/overlay/多设备文件系统无法安全确定限流层")
        fs = found[0]
        device = fs.get("maj:min", "")
        if not device or device.startswith("0:"):
            raise LimitError("文件系统没有可确认的本地块设备号")
        node = self.sys.realpath("/sys/dev/block/" + device)
        if not self.sys.exists(node + "/dev"):
            raise LimitError("当前环境看不到后端块设备 sysfs；请在 Docker 宿主运行")
        partition = device
        if self.sys.exists(node + "/partition"):
            node = str(Path(node).parent)
            device = self.sys.read(node + "/dev").strip()
        if (self.sys.children(node + "/slaves") or "/virtual/" in node
                or Path(node).name.startswith(("dm-", "md", "loop", "ram", "zram", "nbd", "rbd", "drbd", "bcache"))):
            raise LimitError("发现虚拟块设备或 LVM/dm/RAID 设备栈，无法确认单一 I/O 计费层；拒绝自动设置")
        group = self.cgroup(base["pid"])
        if base["id"] not in Path(group).name:
            raise LimitError("cgroup 名称不包含完整容器 ID，无法核实为 Docker 容器专属组")
        for peer in self.peers(base):
            if peer["Id"] != base["id"]:
                peer_group = self.cgroup(peer["State"]["Pid"])
                if peer_group == group or peer_group.startswith(group + "/"):
                    raise LimitError("另一个运行中容器共享或位于目标 cgroup 内")
        if any(self.sys.exists(str(child) + "/cgroup.procs") for child in self.sys.children(group)):
            raise LimitError("目标存在子 cgroup，当前版本不能确认全部后代进程的隔离范围")
        for member in self.sys.read(group + "/cgroup.procs").split():
            try:
                namespace = self.sys.inode(f"/proc/{member}/ns/net")
            except LimitError:
                if not self.sys.exists(f"/proc/{member}"):
                    continue
                raise
            if namespace != base["netns"]:
                raise LimitError("目标 cgroup 混有其他网络命名空间进程，无法确认专属范围")
        io_path = group + "/io.max"
        if not self.sys.exists(io_path):
            raise LimitError("io.max 不存在：内核或父级没有启用容器 I/O 控制器")
        parse_io(self.sys.read(io_path))
        return {
            "generation": self.generation(base), "data_source": source, "filesystem": fs,
            "filesystem_device": partition, "device": device, "device_sysfs": node,
            "cgroup": group, "cgroup_inode": self.sys.inode(group), "io_path": io_path,
            "scope": "目标容器在该块设备上的 I/O；同设备上的目标容器日志也可能计入",
        }


def tc_prefix(binding):
    if binding["pid"] is None:
        return ["tc"]
    return ["nsenter", "--target", str(binding["pid"]), "--net", "--", "tc"]


class Limiter:
    def __init__(self, system, store, container, probe_timeout=15, host_bolt_port=None, bolt_port=7687):
        self.sys = system
        self.store = store
        self.discover = Discovery(system, container, host_bolt_port, bolt_port)
        self.probe_timeout = probe_timeout

    @staticmethod
    def record(state, component, operation, previous):
        state.setdefault("history", []).append({
            "time": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "component": component, "operation": operation,
            "previous": copy.deepcopy(previous),
        })

    def snapshot(self, binding, side):
        root, _ = HANDLES[side]
        prefix = tc_prefix(binding)
        qdiscs = self.sys.run(prefix + ["-j", "-s", "-d", "qdisc", "show", "dev", binding["dev"]], json_output=True)
        # Asking tc about a nonexistent parent fails on some iproute2 versions.
        filters = []
        if any(x.get("handle") == root for x in qdiscs):
            parents = [root, root + "1", root + "2"]
            if any(x.get("handle") == HANDLES[side][1] for x in qdiscs):
                parents.append(HANDLES[side][1])
            for parent in parents:
                rows = self.sys.run(prefix + ["-j", "-s", "filter", "show", "dev", binding["dev"], "parent", parent], json_output=True)
                filters.append({"parent": parent, "rules": rows})
        return {"qdiscs": qdiscs, "filters": filters}

    @staticmethod
    def clean_baseline(snapshot):
        roots = [x for x in snapshot["qdiscs"] if x.get("root")]
        return (
            len(roots) == 1 and roots[0].get("kind") == "noqueue"
            and roots[0].get("handle") == "0:" and len(snapshot["qdiscs"]) == 1
            and not snapshot["filters"]
        )

    def check_network(self, network, owned):
        result = {}
        for side in ("request", "response"):
            snap = self.snapshot(network[side], side)
            if owned and side in owned.get("applied", {}):
                if fingerprint(snap) != owned["applied"][side]:
                    raise LimitError(f"{side} 的规则被外部修改或事务未完成，拒绝覆盖/删除未知规则")
            elif not self.clean_baseline(snap):
                raise LimitError(f"{side} 接口已有非默认 qdisc/filter，拒绝覆盖")
            result[side] = snap
        return result

    def network_commands(self, network, config, fresh=False):
        commands = []
        for side in ("request", "response"):
            binding = network[side]
            prefix = tc_prefix(binding)
            root, child = HANDLES[side]
            if fresh:
                commands.append(prefix + [
                    "qdisc", "add", "dev", binding["dev"], "root", "handle", root,
                    "prio", "bands", "2", "priomap", *(["0"] * 16),
                ])
            commands.append(prefix + [
                "qdisc", "add" if fresh else "change", "dev", binding["dev"],
                "parent", root + "2", "handle", child, "netem", "limit", "4096",
                "delay", f"{config['extra_rtt_ms'] / 2:g}ms",
                # Explicit zero clears a previously configured netem rate.
                "rate", f"{scaled(config[side + '_mbps'], 1_000_000)}bit",
            ])
            if fresh:
                port_key, ip_key = ("dst_port", "dst_ip") if side == "request" else ("src_port", "src_ip")
                commands.append(prefix + [
                    "filter", "add", "dev", binding["dev"], "parent", root,
                    "protocol", "ip", "pref", "49152", "handle", "1", "flower",
                    "skip_hw", "ip_proto", "tcp", ip_key, network["ip"],
                    port_key, str(network["port"]), "classid", root + "2",
                ])
        return commands

    def connections(self, base, network):
        text = self.discover.net_cmd(
            base, "ss", "-H", "-tn", "state", "established", f"( sport = :{network['port']} )",
        )
        result = set()
        for line in text.splitlines():
            try:
                local, remote = (endpoint(x) for x in line.split()[-2:])
            except (ValueError, IndexError):
                continue
            if local == (network["ip"], network["port"]):
                result.add((local, remote))
        return result

    @staticmethod
    def leaf_packets(snapshot, side):
        child = HANDLES[side][1]
        for qdisc in snapshot["qdiscs"]:
            if qdisc.get("handle") == child:
                value = qdisc.get("packets")
                if value is None:
                    value = qdisc.get("stats", {}).get("packets")
                return value
        return None

    def probe(self, base, network, owned=None):
        before = self.connections(base, network)
        snapshots = {side: self.snapshot(network[side], side) for side in HANDLES} if owned else {}
        with socket.create_connection((network["host_ip"], network["host_port"]), timeout=self.probe_timeout) as sock:
            sock.settimeout(self.probe_timeout)
            added = set()
            deadline = time.monotonic() + self.probe_timeout
            while True:
                added = self.connections(base, network) - before
                if added or time.monotonic() >= deadline:
                    break
                time.sleep(0.1)
            if len(added) != 1:
                raise LimitError("TCP 探针未唯一对应到容器后端连接；并发新连接可能干扰，请在较安静时重试")
            local, peer = next(iter(added))
            if peer[0] not in network["host_sources"]:
                raise LimitError("新后端连接来源不是已发现的宿主地址，不能证明本机映射路径")
            # Pre-authentication Bolt negotiation only; no credentials or query.
            start = time.perf_counter()
            sock.sendall(struct.pack("!IIIII", 0x6060B017, 0x00000805, 0x00000404, 0x00000005, 0))
            reply = b""
            while len(reply) < 4:
                chunk = sock.recv(4 - len(reply))
                if not chunk:
                    raise LimitError("后端未完整响应 Bolt 协商，无法证明应用通信路径")
                reply += chunk
            if reply not in (bytes.fromhex("00000805"), bytes.fromhex("00000404"), bytes.fromhex("00000005")):
                raise LimitError("服务未选择支持的 Bolt 版本，无法证明 Bolt 通信路径（TLS-only 需人工核验）")
            elapsed = (time.perf_counter() - start) * 1000
            result = {
                "path_confirmed": True, "client": list(sock.getsockname()), "backend": [list(local), list(peer)],
                "bolt_negotiation_reply_hex": reply.hex(),
                "bolt_negotiation_roundtrip_ms": round(elapsed, 3),
                "throughput_verified": False,
                "note": "仅协商，不认证、不执行查询；该耗时不是纯链路 RTT 或吞吐测试",
            }
            if owned:
                deltas = {}
                for side in HANDLES:
                    old = self.leaf_packets(snapshots[side], side)
                    new = self.leaf_packets(self.snapshot(network[side], side), side)
                    deltas[side] = new - old if old is not None and new is not None else None
                result["managed_queue_packet_deltas"] = deltas
                result["traffic_hit_both_queues"] = all(v is not None and v > 0 for v in deltas.values())
            return result

    def same_generation(self, owned, base):
        return owned.get("binding", {}).get("generation") == self.discover.generation(base)

    @staticmethod
    def same_network(old, new):
        keys = ("generation", "ip", "port", "published", "network", "bridge", "request", "response")
        return all(old.get(k) == new.get(k) for k in keys)

    @staticmethod
    def same_disk(old, new):
        keys = ("cgroup", "cgroup_inode", "device", "device_sysfs", "data_source")
        return all(old.get(k) == new.get(k) for k in keys)

    def old_network_gone(self, owned):
        old = owned["binding"]["request"]
        links = self.sys.run(["ip", "-j", "link", "show"], json_output=True)
        # A renamed interface may still carry our old rules. Be conservative
        # even if either identifier was reused for an unrelated interface.
        host_gone = not any(x["ifindex"] == old["ifindex"] or x["ifname"] == old["dev"] for x in links)
        # The old netns may be kept alive independently of Docker; never enter
        # the saved PID to manipulate it. Only treat it as gone if absent.
        old_ns = owned["binding"]["generation"]["netns"]
        return host_gone and old_ns not in self.sys.network_namespace_inodes()

    def old_disk_gone(self, owned):
        binding = owned["binding"]
        return (
            not self.sys.exists(binding["cgroup"])
            or self.sys.inode(binding["cgroup"]) != binding["cgroup_inode"]
        )

    def network_set(self, state, base, config, *, dry_run=False, reapply=False):
        network = self.discover.network(base)
        old = state.get("network")
        stale = old is not None and not self.same_network(old["binding"], network)
        if stale:
            if not reapply:
                raise LimitError("容器已重启或网络身份改变；请检查 status 后显式 reapply --network")
            if not self.old_network_gone(old):
                raise LimitError("旧 veth 尚存在，无法确认旧规则可安全遗忘；拒绝重新应用")
        active = None if stale else old
        if active and active.get("phase") != "active":
            raise LimitError("网络上次事务未完成；先检查 status，规则指纹匹配时可用 network restore 清理")
        snapshots = self.check_network(network, active)
        if not any(config.values()):
            return self.network_restore(state, base, dry_run=dry_run)
        commands = self.network_commands(network, config, fresh=active is None)
        plan = {
            "component": "network", "binding": network, "config": config,
            "per_direction_delay_ms": config["extra_rtt_ms"] / 2,
            "commands": commands, "dry_run": dry_run,
            "path_confirmed": False, "rules_configured": False,
            "traffic_verified": False, "throughput_verified": False,
        }
        if dry_run:
            plan["requires"] = "实际应用前自动进行 TCP/Bolt 路径探针；此预览未发探针或修改规则"
            return plan
        evidence = self.probe(base, network, active)
        self.assert_identity(base, network=network)
        self.check_network(network, active)
        previous = copy.deepcopy(old)
        managed = {
            "binding": network, "config": config, "phase": "updating",
            "applied": copy.deepcopy(active.get("applied", {})) if active else {},
            "baseline": active["baseline"] if active else snapshots,
        }
        state["network"] = managed
        self.store.save(state)
        try:
            for command in commands:
                # Catch external changes between commands as well.
                self.check_network(network, managed if managed["applied"] else None)
                self.assert_identity(base, network=network)
                self.sys.run(command)
                side = "response" if command[0] == "nsenter" else "request"
                managed["applied"][side] = fingerprint(self.snapshot(network[side], side))
                self.store.save(state)
            managed["phase"] = "active"
            self.record(state, "network", "reapply" if reapply else "set", previous)
            self.store.save(state)
        except Exception as exc:
            # Restore only if the last recorded, owned shapes still match.
            try:
                self.check_network(network, managed)
                if active:
                    for command in self.network_commands(network, active["config"], fresh=False):
                        self.assert_identity(base, network=network)
                        self.check_network(network, managed)
                        self.sys.run(command)
                        side = "response" if command[0] == "nsenter" else "request"
                        managed["applied"][side] = fingerprint(self.snapshot(network[side], side))
                        self.store.save(state)
                    previous["applied"] = {
                        side: fingerprint(self.snapshot(network[side], side)) for side in HANDLES
                    }
                    state["network"] = previous
                else:
                    for side in list(managed["applied"]):
                        self.assert_identity(base, network=network)
                        self.check_network(network, managed)
                        self.delete_root(network[side])
                        managed["applied"].pop(side)
                    if previous:
                        state["network"] = previous
                    else:
                        state.pop("network", None)
                self.store.save(state)
            except Exception as rollback:
                managed["phase"] = "conflict_or_partial"
                self.store.save(state)
                raise LimitError(f"配置失败：{exc}；无法安全自动恢复：{rollback}。请检查 status，不覆盖未知规则。") from exc
            raise LimitError(f"配置失败，已恢复本次修改前的网络规则：{exc}") from exc
        plan.update({"path_confirmed": True, "path_evidence": evidence, "rules_configured": True})
        try:
            plan["traffic_check"] = self.probe(base, network, managed)
            plan["traffic_verified"] = plan["traffic_check"].get("traffic_hit_both_queues", False)
        except (LimitError, OSError) as exc:
            plan["traffic_check"] = {"verified": False, "reason": str(exc)}
        return plan

    def assert_identity(self, base, *, network=None, disk=None):
        current = self.discover.base()
        if self.discover.generation(current) != self.discover.generation(base):
            raise LimitError("操作过程中容器身份发生变化，停止修改")
        if current["source_id"] != base["source_id"] or current["storage"] != base["storage"]:
            raise LimitError("操作过程中源容器或数据存储身份发生变化，停止修改")
        if network and not self.same_network(network, self.discover.network(current)):
            raise LimitError("操作过程中网络端点发生变化，停止修改")
        if disk and not self.same_disk(disk, self.discover.disk(current)):
            raise LimitError("操作过程中 cgroup/设备发生变化，停止修改")

    def delete_root(self, binding):
        self.sys.run(tc_prefix(binding) + ["qdisc", "del", "dev", binding["dev"], "root"])

    def network_restore(self, state, base, *, dry_run=False):
        old = state.get("network")
        if not old:
            return {"component": "network", "changed": False, "message": "没有本工具管理的网络规则"}
        network = self.discover.network(base)
        if not self.same_network(old["binding"], network):
            if not self.old_network_gone(old):
                raise LimitError("旧 veth 仍存在且容器身份已改变，拒绝删除可能属于其他路径的规则")
            if not dry_run:
                self.record(state, "network", "restore_disappeared", old)
                state.pop("network")
                self.store.save(state)
            return {"component": "network", "old_objects_gone": True, "dry_run": dry_run, "new_path_untouched": True}
        self.check_network(network, old)
        commands = [
            tc_prefix(network[side]) + ["qdisc", "del", "dev", network[side]["dev"], "root"]
            for side in old["applied"]
        ]
        if not dry_run:
            original = copy.deepcopy(old)
            for side in list(old["applied"]):
                self.assert_identity(base, network=network)
                self.check_network(network, old)
                self.delete_root(network[side])
                old["applied"].pop(side)
                self.store.save(state)
                if not self.clean_baseline(self.snapshot(network[side], side)):
                    raise LimitError("删除本工具根队列后未恢复默认 noqueue，请检查；未改动其他规则")
            self.record(state, "network", "restore", original)
            state.pop("network")
            self.store.save(state)
        return {"component": "network", "dry_run": dry_run, "commands": commands, "restores": "原默认 noqueue"}

    def io_values(self, disk):
        return parse_io(self.sys.read(disk["io_path"])).get(disk["device"], dict.fromkeys(IO_KEYS, "max"))

    def check_disk(self, disk, owned):
        values = self.io_values(disk)
        if owned:
            if owned.get("phase") != "active":
                raise LimitError("磁盘上次事务未完成；须检查状态文件 pending_writes 与 io.max，拒绝自动覆盖")
            for key, applied in owned["applied"].items():
                if values[key] != applied:
                    raise LimitError(f"io.max 的 {key} 被其他程序改变，拒绝覆盖/恢复未知限额")
        return values

    def disk_set(self, state, base, requested, *, dry_run=False, reapply=False):
        disk = self.discover.disk(base)
        old = state.get("disk")
        stale = old is not None and (not self.same_generation(old, base) or not self.same_disk(old["binding"], disk))
        active = old
        if stale:
            if not reapply:
                raise LimitError("容器/cgroup 身份改变；请检查 status 后显式 reapply --disk")
            same_group = disk["cgroup"] == old["binding"]["cgroup"] and disk["cgroup_inode"] == old["binding"]["cgroup_inode"]
            if not same_group:
                if not self.old_disk_gone(old):
                    raise LimitError("旧 cgroup 仍存在，拒绝遗忘仍可能有效的旧限额")
                active = None
        if active and (disk["device"], disk["device_sysfs"]) != (active["binding"]["device"], active["binding"]["device_sysfs"]):
            raise LimitError("数据后端设备已变化；先检查并恢复旧设备状态")
        current = self.check_disk(disk, active)
        managed = copy.deepcopy(active or {"baseline": current, "applied": {}, "config": {}})
        managed["binding"] = disk
        writes = {}
        for key, value in requested.items():
            if value == 0:
                if key in managed["applied"]:
                    writes[key] = managed["baseline"][key]
                    managed["applied"].pop(key)
                    managed["config"].pop(key, None)
                continue
            if key not in managed["applied"]:
                if current[key] != "max":
                    raise LimitError(f"{key} 已有非本工具的限额 {current[key]}，拒绝覆盖")
                managed["baseline"][key] = current[key]
            writes[key] = str(value)
            managed["applied"][key] = str(value)
            managed["config"][key] = value
        plan = {
            "component": "disk", "binding": disk, "current": current, "writes": writes,
            "dry_run": dry_run, "rules_configured": False,
            "traffic_verified": False, "throughput_verified": False,
            "note": "缓存命中不触发等量块读取；IOPS 上限不能精确模拟真实磁盘时延。实际计费须观察 io.stat。",
        }
        if dry_run or not writes:
            return plan
        self.assert_identity(base, disk=disk)
        checked = self.check_disk(disk, active)
        if any(checked[k] != current[k] for k in writes):
            raise LimitError("准备设置时 io.max 已变化，拒绝覆盖")
        line = disk["device"] + " " + " ".join(f"{key}={value}" for key, value in writes.items())
        # A crash after writing is detected; ambiguous partial writes are not
        # automatically overwritten. Preserve the original values for review.
        previous = copy.deepcopy(old)
        managed["phase"] = "pending"
        managed["pending_writes"] = writes
        state["disk"] = managed
        self.store.save(state)
        try:
            self.sys.write(disk["io_path"], line)
            actual = self.io_values(disk)
            if any(actual[k] != v for k, v in writes.items()):
                raise LimitError("内核没有接受预期 io.max 设置")
        except Exception as exc:
            actual = self.io_values(disk)
            if all(actual[k] == current[k] for k in writes):
                if previous:
                    state["disk"] = previous
                else:
                    state.pop("disk", None)
                self.store.save(state)
            else:
                managed["phase"] = "conflict_or_partial"
                self.store.save(state)
            raise LimitError(f"磁盘设置未完成，请检查 status：{exc}") from exc
        managed.pop("pending_writes")
        managed["phase"] = "active"
        self.record(state, "disk", "reapply" if reapply else "set", previous)
        if managed["applied"]:
            state["disk"] = managed
        else:
            state.pop("disk", None)
        self.store.save(state)
        plan["rules_configured"] = True
        return plan

    def disk_restore(self, state, base, *, dry_run=False):
        old = state.get("disk")
        if not old:
            return {"component": "disk", "changed": False, "message": "没有本工具管理的磁盘限额"}
        disk = self.discover.disk(base)
        if not self.same_generation(old, base) and self.old_disk_gone(old):
            if not dry_run:
                self.record(state, "disk", "restore_disappeared", old)
                state.pop("disk")
                self.store.save(state)
            return {"component": "disk", "old_objects_gone": True, "new_cgroup_untouched": True, "dry_run": dry_run}
        if (disk["cgroup"], disk["cgroup_inode"], disk["device"]) != (
            old["binding"]["cgroup"], old["binding"]["cgroup_inode"], old["binding"]["device"]
        ):
            raise LimitError("磁盘恢复身份不匹配，拒绝写入其他 cgroup/设备")
        self.check_disk(disk, old)
        writes = {k: old["baseline"][k] for k in old["applied"]}
        if not dry_run:
            self.assert_identity(base, disk=disk)
            self.check_disk(disk, old)
            original = copy.deepcopy(old)
            old.update(phase="restoring", pending_writes=writes)
            self.store.save(state)
            try:
                self.sys.write(disk["io_path"], disk["device"] + " " + " ".join(f"{k}={v}" for k, v in writes.items()))
                actual = self.io_values(disk)
                if any(actual[k] != v for k, v in writes.items()):
                    raise LimitError("磁盘原值未恢复")
            except Exception as exc:
                old["phase"] = "conflict_or_partial"
                self.store.save(state)
                raise LimitError(f"磁盘恢复未完成，保留原值和待写记录以供检查：{exc}") from exc
            self.record(state, "disk", "restore", original)
            state.pop("disk")
            self.store.save(state)
        return {"component": "disk", "binding": disk, "restore_fields": writes, "dry_run": dry_run}

    def status(self, state, base):
        result = {
            "container": base["info"]["Name"].lstrip("/"), "generation": self.discover.generation(base),
            "source_id": base["source_id"], "storage": base["storage"],
            "history": state.get("history", []),
            "preserved_docker_resources": base["info"]["HostConfig"],
            "state_file": str(self.store.path), "modifications_performed": False,
        }
        for component, discover in (("network", self.discover.network), ("disk", self.discover.disk)):
            old = state.get(component)
            section = {"supported": False, "managed": bool(old)}
            if old:
                section["saved_binding"] = old["binding"]
                section["phase"] = old.get("phase")
                section["desired"] = old.get("config")
            try:
                binding = discover(base)
                section.update({"supported": True, "binding": binding})
                if old:
                    section["stale"] = not self.same_generation(old, base) or not (
                        self.same_network(old["binding"], binding) if component == "network"
                        else self.same_disk(old["binding"], binding)
                    )
                if component == "network":
                    section["queues"] = {side: self.snapshot(binding[side], side) for side in HANDLES}
                    if not old or not section["stale"]:
                        self.check_network(binding, old)
                else:
                    section["io_max"] = self.io_values(binding)
                    section["io_stat"] = self.sys.read(binding["cgroup"] + "/io.stat").strip()
                    if old and not section["stale"]:
                        self.check_disk(binding, old)
                section["conflict"] = False
                result[component] = section
            except LimitError as exc:
                section.update({"conflict": True, "reason": str(exc)})
                result[component] = section
        result["verification"] = {
            "rules": "查看 managed、phase、queues/io_max；supported 不表示已安装规则",
            "traffic": "未主动验证；用 probe 检查 Bolt 路径和队列计数，吞吐仍须独立测量",
        }
        return result


def format_status(result):
    """Show limits without presenting stale saved values as current settings."""
    def amount(value, unit="", divisor=1, zero_unlimited=False):
        if value == "max":
            return "不限速"
        try:
            parsed = Decimal(str(value)) / divisor
        except InvalidOperation:
            return "未知"
        if not parsed.is_finite() or parsed < 0:
            return "未知"
        if zero_unlimited and parsed == 0:
            return "不限速"
        text = format(parsed.normalize(), "f")
        return f"{text} {unit}" if unit else text

    lines = [f"容器：{result['container']}"]
    network = result.get("network", {})
    if network.get("reason") or not network.get("supported") or network.get("conflict"):
        lines.append("网络：无法确认当前限额；" + network.get("reason", "检查失败，请用 status --json 查看详情"))
    elif network.get("stale"):
        lines.append("网络：保存配置已过期，当前限额无法确认；请用 status --json 查看详情")
    elif network.get("managed") and network.get("phase") != "active":
        lines.append(f"网络：事务未完成（{network.get('phase', '未知')}），请用 status --json 查看详情")
    elif not network.get("managed"):
        lines.append("网络：未启用本工具限速")
    else:
        config = network.get("desired") or {}
        request = amount(config.get("request_mbps"), "Mbps", zero_unlimited=True)
        response = amount(config.get("response_mbps"), "Mbps", zero_unlimited=True)
        delay = amount(config.get("extra_rtt_ms"), "ms")
        lines.append(f"网络：请求 {request}；响应 {response}；额外 RTT {delay}")

    disk = result.get("disk", {})
    current = disk.get("io_max")
    if current:
        read = amount(current.get("rbps"), "MB/s", divisor=1_000_000)
        write = amount(current.get("wbps"), "MB/s", divisor=1_000_000)
        lines.append(f"磁盘：读取 {read}；写入 {write}")
        lines.append(f"IOPS：读取 {amount(current.get('riops'))}；写入 {amount(current.get('wiops'))}")
        if disk.get("reason") or disk.get("conflict"):
            lines.append("磁盘提示：" + disk.get("reason", "规则冲突，请用 status --json 查看详情"))
        elif disk.get("stale"):
            lines.append("磁盘提示：保存配置已过期；以上为当前 cgroup 的实际限额")
        elif disk.get("managed") and disk.get("phase") != "active":
            lines.append("磁盘提示：上次事务未完成，请用 status --json 查看详情")
    else:
        lines.append("磁盘：无法读取当前限额；" + disk.get("reason", "请用 status --json 查看详情"))
    return "\n".join(lines)


def build_parser():
    parser = argparse.ArgumentParser(
        description="warehouse 测试容器独立网络/磁盘限速；必须显式指定目标，默认 status 只读。",
    )
    parser.add_argument("--container", required=True, help="目标测试容器名称或 ID；拒绝源容器")
    parser.add_argument("--host-bolt-port", type=int, help="端口映射有歧义时选择宿主机 Bolt 端口")
    parser.add_argument("--bolt-port", type=int, default=7687, help="容器内 Bolt TCP 端口，默认标准端口 7687")
    parser.add_argument("--state-dir", default=STATE_DIR)
    parser.add_argument("--probe-timeout", type=number, default=15)
    parser.add_argument("--dry-run", action="store_true", help="只读发现/冲突检查并打印计划，不发网络探针、不设置规则")
    commands = parser.add_subparsers(dest="command")
    status = commands.add_parser("status", help="只读查看网络/磁盘限额摘要")
    status.add_argument("--json", dest="json_output", action="store_true", help="输出完整 JSON，包含接口、cgroup、规则与计数器")
    probe = commands.add_parser("probe", help="主动进行未认证 Bolt 协商，不执行查询/写入")
    probe.add_argument("--samples", type=int, default=1)
    for name in ("network", "disk"):
        group = commands.add_parser(name)
        action = group.add_subparsers(dest="action", required=True)
        setter = action.add_parser("set")
        if name == "network":
            setter.add_argument("--mbps", type=number, help="每个方向各自的 Mbps 上限；0 关闭带宽限制")
            setter.add_argument("--request-mbps", type=number)
            setter.add_argument("--response-mbps", type=number)
            setter.add_argument("--extra-rtt-ms", type=number, help="额外 RTT，两个方向各增加一半；0 关闭额外延迟")
        else:
            setter.add_argument("--read-mbs", type=number, help="十进制 MB/s；0 恢复本工具应用前值")
            setter.add_argument("--write-mbs", type=number)
            setter.add_argument("--read-iops", type=iops_number)
            setter.add_argument("--write-iops", type=iops_number)
        action.add_parser("restore")
    reapply = commands.add_parser("reapply", help="显式将保存的配置应用到重启后的新路径")
    reapply.add_argument("--network", action="store_true")
    reapply.add_argument("--disk", action="store_true")
    return parser


def main(argv=None, *, system=None, store=None, limiter=None):
    parser = build_parser()
    args = parser.parse_args(argv)
    args.command = args.command or "status"
    if not 1 <= args.bolt_port <= 65535 or args.host_bolt_port is not None and not 1 <= args.host_bolt_port <= 65535:
        parser.error("Bolt 端口必须在 1 到 65535 之间")
    if args.probe_timeout <= 0:
        parser.error("--probe-timeout 必须大于 0")
    if args.command == "probe" and not 1 <= args.samples <= 20:
        parser.error("--samples 必须在 1 到 20 之间")
    if args.command == "probe" and args.dry_run:
        parser.error("--dry-run 不能与主动 probe 同用；请用 status 只读查看路径")
    if args.command == "network" and args.action == "set":
        if all(getattr(args, k) is None for k in ("mbps", "request_mbps", "response_mbps", "extra_rtt_ms")):
            parser.error("至少指定一个网络参数")
    requested = {}
    if args.command == "disk" and args.action == "set":
        for arg, key in (("read_mbs", "rbps"), ("write_mbs", "wbps"), ("read_iops", "riops"), ("write_iops", "wiops")):
            value = getattr(args, arg)
            if value is not None:
                try:
                    requested[key] = scaled(value, 1_000_000) if arg.endswith("mbs") else value
                except LimitError as exc:
                    parser.error(str(exc))
        if not requested:
            parser.error("至少指定一个磁盘参数")
    system = system or System()
    changes = args.command in ("network", "disk", "reapply")
    try:
        discovery = limiter.discover if limiter else Discovery(system, args.container, args.host_bolt_port, args.bolt_port)
        base = discovery.base()
        store = store or Store(args.state_dir, base["id"])
        limiter = limiter or Limiter(system, store, args.container, args.probe_timeout, args.host_bolt_port, args.bolt_port)
        if changes and not args.dry_run and os.geteuid() != 0:
            raise LimitError("实际设置/恢复需要 root；请使用 sudo ./run_in_lade.sh python ...")
        context = store.lock() if changes and not args.dry_run else contextlib.nullcontext()
        with context:
            state = store.load()
            base = limiter.discover.base()
            if state.get("container_id") != base["id"]:
                raise LimitError("状态来自其他容器，拒绝复用")
            for component in ("network", "disk"):
                if component in state and state[component].get("binding", {}).get("generation", {}).get("id") != base["id"]:
                    raise LimitError("组件记录来自其他容器，拒绝复用状态")
            if state.get("source_id", base["source_id"]) != base["source_id"]:
                raise LimitError("源容器身份已变化，须人工核实原状态；拒绝复用")
            state.update(container=base["info"]["Name"].lstrip("/"), source_id=base["source_id"])
            if args.command == "status":
                result = limiter.status(state, base)
            elif args.command == "probe":
                network = limiter.discover.network(base)
                old = state.get("network")
                if old and not limiter.same_network(old["binding"], network):
                    raise LimitError("保存的网络配置属于旧容器路径，先检查 status")
                limiter.check_network(network, old)
                samples = [limiter.probe(base, network, old) for _ in range(args.samples)]
                result = {"component": "probe", "samples": samples, "rules_modified": False}
            elif args.command == "network":
                if args.action == "restore":
                    result = limiter.network_restore(state, base, dry_run=args.dry_run)
                else:
                    config = merge_network(state.get("network", {}).get("config"), args)
                    result = limiter.network_set(state, base, config, dry_run=args.dry_run)
            elif args.command == "disk":
                if args.action == "restore":
                    result = limiter.disk_restore(state, base, dry_run=args.dry_run)
                else:
                    result = limiter.disk_set(state, base, requested, dry_run=args.dry_run)
            else:
                result = {}
                groups = [x for x in ("network", "disk") if getattr(args, x)] or ["network", "disk"]
                for group in groups:
                    if group not in state:
                        result[group] = {"message": "没有保存的配置"}
                    elif group == "network":
                        result[group] = limiter.network_set(
                            state, base, state[group]["config"], dry_run=args.dry_run, reapply=True,
                        )
                    else:
                        result[group] = limiter.disk_set(
                            state, base, state[group]["config"], dry_run=args.dry_run, reapply=True,
                        )
            if args.command == "status" and not getattr(args, "json_output", False):
                print(format_status(result))
            else:
                print(json.dumps(result, ensure_ascii=False, indent=2))
            return 0
    except (LimitError, OSError, ValueError, KeyError) as exc:
        print(json.dumps({
            "error": str(exc), "container": args.container,
            "hint": "先在 Docker 宿主使用 sudo 运行 status；无法确认隔离范围时不会开始配置。修改途中失败请检查状态文件。",
        }, ensure_ascii=False, indent=2), file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
