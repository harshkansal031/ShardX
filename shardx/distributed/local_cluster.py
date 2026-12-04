import json
import socket
import subprocess
import sys
import time
from pathlib import Path

import httpx

from shardx.distributed.client import (
    HttpShardClient, ReplicatedClient, ShardError)
from shardx.storage.files import StorageError, replace_file, to_json


def find_free_ports(count):
    # keep them all open until the end so we don't get the same port twice
    sockets = [socket.socket() for _ in range(count)]
    for s in sockets:
        s.bind(("127.0.0.1", 0))
    ports = [s.getsockname()[1] for s in sockets]
    for s in sockets:
        s.close()
    return ports


class LocalCluster:
    """Runs every shard as a process on this computer.

    With replicas, each shard has two processes called copy 0 and copy 1.
    cluster.json remembers which one is the primary.
    """

    def __init__(self, path, shard_count=3, replicas=False):
        self.path = Path(path)
        self.shard_count = shard_count
        self.replicas = replicas
        self.copies = 2 if replicas else 1
        self.primaries = [0] * shard_count
        self.processes = {}  # (shard id, copy) -> process

        nodes = [(shard_id, copy) for shard_id in range(shard_count)
                 for copy in range(self.copies)]
        ports = find_free_ports(len(nodes))
        self.ports = dict(zip(nodes, ports))
        self.load_config()

    @classmethod
    def open(cls, path):
        """Open a cluster that was made before."""
        config = json.loads((Path(path) / "cluster.json").read_bytes())
        return cls(path, config["shard_count"], config["replicas"])

    def load_config(self):
        path = self.path / "cluster.json"
        if not path.exists():
            self.path.mkdir(parents=True, exist_ok=True)
            self.save_config()
            return
        config = json.loads(path.read_bytes())
        if (config["shard_count"] != self.shard_count
                or config["replicas"] != self.replicas):
            raise StorageError(f"{self.path} was made with {config}")
        self.primaries = config["primaries"]

    def save_config(self):
        replace_file(self.path / "cluster.json", to_json({
            "shard_count": self.shard_count,
            "replicas": self.replicas,
            "primaries": self.primaries,
        }))

    def __enter__(self):
        self.start()
        return self

    def __exit__(self, *args):
        self.stop()

    def start(self):
        try:
            self.repair()
        except BaseException:
            self.stop()
            raise

    def url(self, shard_id, copy):
        return f"http://127.0.0.1:{self.ports[shard_id, copy]}"

    def make_clients(self):
        """Return the clients for a coordinator."""
        clients = []
        for shard_id, primary in enumerate(self.primaries):
            client = HttpShardClient(self.url(shard_id, primary))
            if self.replicas:
                client = ReplicatedClient(
                    client, HttpShardClient(self.url(shard_id, 1 - primary)))
            clients.append(client)
        return clients

    def start_shard(self, shard_id, copy=0):
        command = [
            sys.executable, "-m", "shardx.distributed.shard_server",
            "--id", str(shard_id),
            "--count", str(self.shard_count),
            "--port", str(self.ports[shard_id, copy]),
            "--data", str(self.path / f"shard-{shard_id}-{copy}"),
            "--exit-with-parent",
        ]
        if copy != self.primaries[shard_id]:
            command += ["--role", "replica"]
        elif self.replicas:
            command += ["--replica-url", self.url(shard_id, 1 - copy)]
        self.processes[shard_id, copy] = subprocess.Popen(
            command, stdin=subprocess.PIPE)

    def wait_for_shard(self, shard_id, copy=0, seconds=30):
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            if not self.is_running(shard_id, copy):
                raise RuntimeError(f"shard {shard_id} stopped while starting")
            try:
                httpx.get(self.url(shard_id, copy) + "/health", trust_env=False)
                return
            except httpx.HTTPError:
                time.sleep(0.05)
        raise RuntimeError(f"shard {shard_id} didn't start in time")

    def is_running(self, shard_id, copy=0):
        process = self.processes.get((shard_id, copy))
        return process is not None and process.poll() is None

    def status(self):
        """Return what every process is doing."""
        nodes = []
        for shard_id, copy in self.ports:
            is_primary = self.primaries[shard_id] == copy
            node = {"shard": shard_id, "copy": copy,
                    "role": "primary" if is_primary else "replica",
                    "running": self.is_running(shard_id, copy)}
            if node["running"]:
                try:
                    answer = httpx.get(self.url(shard_id, copy) + "/status",
                                       trust_env=False).json()
                    for name in ("term", "last_seq", "synced",
                                 "replica_in_sync", "replica_lag"):
                        if name in answer:
                            node[name] = answer[name]
                except httpx.HTTPError as error:
                    node["error"] = repr(error)
            nodes.append(node)
        return nodes

    def repair(self):
        """Start every process that isn't running and return which ones."""
        stopped = [node for node in self.ports if not self.is_running(*node)]
        for node in stopped:
            self.start_shard(*node)
        for node in stopped:
            self.wait_for_shard(*node)
        return stopped

    def promote(self, shard_id):
        """Make the replica the primary. The old primary becomes the replica.

        The coordinator's client has to be switched after this.
        """
        if not self.replicas:
            raise ValueError("there are no replicas")
        old = self.primaries[shard_id]
        new = 1 - old
        try:
            url = self.url(shard_id, new)
            status = httpx.get(url + "/status", trust_env=False).json()
            if not status["synced"]:
                raise ShardError("the replica is incomplete")
            self.kill_shard(shard_id, old)
            # Saved before the switch. If we crash in between, the new one
            # just starts as primary next time.
            self.primaries[shard_id] = new
            self.save_config()
            response = httpx.post(
                url + "/promote", trust_env=False,
                json={"replica_url": self.url(shard_id, old)})
            if response.status_code != 200:
                raise ShardError(f"can't promote the replica: {response.text}")
        except (httpx.HTTPError, ShardError) as error:
            if self.primaries[shard_id] == new:
                # stop it, so that repair starts it again as primary
                self.kill_shard(shard_id, new)
            raise ShardError(f"can't promote the replica: {error!r}") from error
        self.start_shard(shard_id, old)
        self.wait_for_shard(shard_id, old)

    def kill_shard(self, shard_id, copy=0):
        process = self.processes.pop((shard_id, copy), None)
        if process:
            process.kill()
            process.wait()
            process.stdin.close()

    def stop(self):
        for process in self.processes.values():
            process.kill()
        for node in list(self.processes):
            self.kill_shard(*node)
