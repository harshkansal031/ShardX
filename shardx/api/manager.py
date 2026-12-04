import asyncio
import re
import shutil
from pathlib import Path

from shardx.distributed.client import ShardError
from shardx.distributed.coordinator import Coordinator
from shardx.distributed.local_cluster import LocalCluster
from shardx.utils.cache import QueryCache


class IndexNotFound(Exception):
    pass


class Index:
    """One index with its shard processes and coordinator."""

    def __init__(self, cluster):
        self.cluster = cluster
        self.coordinator = Coordinator(
            cluster.make_clients(), cache=QueryCache())
        self.lock = asyncio.Lock()  # only one repair or promotion at a time

    async def shards(self):
        return await asyncio.to_thread(self.cluster.status)

    async def repair(self):
        async with self.lock:
            return await asyncio.to_thread(self.cluster.repair)

    async def promote(self, shard_id):
        if not 0 <= shard_id < self.cluster.shard_count:
            raise ValueError(f"there is no shard {shard_id}")
        async with self.lock:
            old = self.cluster.primaries[shard_id]
            try:
                await asyncio.to_thread(self.cluster.promote, shard_id)
            finally:
                # it can fail after the roles were already changed
                if self.cluster.primaries[shard_id] != old:
                    self.coordinator.clients[shard_id].switch()
                    self.coordinator.generation += 1

    async def close(self):
        await self.coordinator.close()
        await asyncio.to_thread(self.cluster.stop)


class IndexManager:
    """Creates indexes and opens the existing ones, each in its own folder."""

    def __init__(self, path):
        self.path = Path(path)
        self.indexes = {}
        self.broken = {}  # name -> why it could not be opened
        self.lock = asyncio.Lock()

    async def open_all(self):
        for config in sorted(self.path.glob("index-*/cluster.json")):
            name = config.parent.name.removeprefix("index-")
            try:
                cluster = LocalCluster.open(config.parent)
                await asyncio.to_thread(cluster.start)
                self.indexes[name] = Index(cluster)
            except Exception as error:
                # the other indexes should still work
                self.broken[name] = str(error)
                print(f"could not open index {name}: {error}")

    async def create(self, name, shard_count, replicas):
        # the name becomes a folder, so don't allow things like ../
        if not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,49}", name):
            raise ValueError(
                "a name can only have a-z, 0-9, - and _, up to 50 characters")
        async with self.lock:
            path = self.path / f"index-{name}"
            if name in self.indexes or path.exists():
                raise ValueError(f"index {name} already exists")
            try:
                cluster = LocalCluster(path, shard_count, replicas)
                await asyncio.to_thread(cluster.start)
            except Exception:
                shutil.rmtree(path, ignore_errors=True)
                raise
            self.indexes[name] = Index(cluster)

    def get(self, name):
        if name in self.broken:
            raise ShardError(f"index {name} is broken: {self.broken[name]}")
        if name not in self.indexes:
            raise IndexNotFound(f"there is no index {name}")
        return self.indexes[name]

    async def close(self):
        for index in self.indexes.values():
            await index.close()
