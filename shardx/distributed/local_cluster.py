import socket
import subprocess
import sys
import time
from pathlib import Path

import httpx


def find_free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class LocalCluster:
    """Starts every shard as a process on this computer.

    Used for the example and the tests.
    """

    def __init__(self, path, shard_count=3):
        self.path = Path(path)
        self.shard_count = shard_count
        self.ports = [find_free_port() for _ in range(shard_count)]
        self.urls = [f"http://127.0.0.1:{port}" for port in self.ports]
        self.processes = {}

    def __enter__(self):
        try:
            for shard_id in range(self.shard_count):
                self.start_shard(shard_id)
            for shard_id in range(self.shard_count):
                self.wait_for_shard(shard_id)
        except BaseException:
            self.stop()
            raise
        return self

    def __exit__(self, *args):
        self.stop()

    def start_shard(self, shard_id):
        self.processes[shard_id] = subprocess.Popen([
            sys.executable, "-m", "shardx.distributed.shard_server",
            "--id", str(shard_id),
            "--count", str(self.shard_count),
            "--port", str(self.ports[shard_id]),
            "--data", str(self.path / f"shard-{shard_id}"),
        ])

    def wait_for_shard(self, shard_id, seconds=30):
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            if self.processes[shard_id].poll() is not None:
                raise RuntimeError(f"shard {shard_id} stopped while starting")
            try:
                httpx.get(self.urls[shard_id] + "/health", trust_env=False)
                return
            except httpx.HTTPError:
                time.sleep(0.05)
        raise RuntimeError(f"shard {shard_id} didn't start in time")

    def kill_shard(self, shard_id):
        process = self.processes.pop(shard_id)
        process.kill()
        process.wait()

    def stop(self):
        for shard_id in list(self.processes):
            self.kill_shard(shard_id)
