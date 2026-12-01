import asyncio
import subprocess
import sys
import time

import httpx
import pytest

from shardx.core.document import Document
from shardx.core.engine import SearchEngine
from shardx.distributed.client import ShardError
from shardx.distributed.coordinator import Coordinator
from shardx.distributed.local_cluster import LocalCluster


def test_failover_with_real_processes(tmp_path):
    docs = [Document(f"doc-{i}", f"shared word{i}") for i in range(20)]
    engine = SearchEngine()
    for doc in docs:
        engine.add(doc)

    async def run(cluster):
        coordinator = Coordinator(cluster.make_clients())
        for doc in docs:
            await coordinator.index_document(doc)
        mine = [d for d in docs if coordinator.router.route(d.doc_id) == 0]

        # without the primary searching works, but changing doesn't
        cluster.kill_shard(0, 0)
        for _ in range(3):
            response = await coordinator.search("shared", k=100)
            assert not response.partial
            assert response.results == engine.search("shared", k=100)
        with pytest.raises(ShardError):
            await coordinator.index_document(mine[0])

        await asyncio.to_thread(cluster.promote, 0)
        coordinator.clients[0].switch()
        changed = Document(mine[0].doc_id, "shared changed")
        await coordinator.index_document(changed)
        engine.update(changed)

        # now the first copy is the replica and should have everything
        cluster.kill_shard(0, 1)
        assert await coordinator.get_document(changed.doc_id) == changed
        assert await asyncio.to_thread(cluster.repair) == [(0, 1)]
        await coordinator.close()

    with LocalCluster(tmp_path, shard_count=2, replicas=True) as cluster:
        asyncio.run(run(cluster))

    # the new roles are remembered after stopping everything
    async def check(cluster):
        assert cluster.primaries == [1, 0]
        coordinator = Coordinator(cluster.make_clients())
        response = await coordinator.search("shared", k=100)
        assert response.results == engine.search("shared", k=100)
        await coordinator.index_document(changed_again)
        await coordinator.close()

    changed_again = Document("doc-0", "again")
    with LocalCluster(tmp_path, shard_count=2, replicas=True) as cluster:
        asyncio.run(check(cluster))


PARENT = """
import sys, time
from shardx.distributed.local_cluster import LocalCluster
cluster = LocalCluster(sys.argv[1], shard_count=1)
cluster.start()
print(cluster.url(0, 0), flush=True)
time.sleep(60)
"""


def test_shards_stop_when_parent_is_killed(tmp_path):
    parent = subprocess.Popen([sys.executable, "-c", PARENT, str(tmp_path)],
                              stdout=subprocess.PIPE, text=True)
    url = parent.stdout.readline().strip()
    assert httpx.get(url + "/health", trust_env=False).status_code == 200
    parent.kill()
    parent.wait()
    parent.stdout.close()
    for _ in range(50):
        try:
            httpx.get(url + "/health", trust_env=False, timeout=0.5)
        except httpx.HTTPError:
            return
        time.sleep(0.1)
    pytest.fail("the shard is still running")
