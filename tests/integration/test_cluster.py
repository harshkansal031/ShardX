import asyncio

import pytest

from shardx.core.document import Document
from shardx.core.engine import SearchEngine
from shardx.distributed.client import HttpShardClient, ShardError
from shardx.distributed.coordinator import Coordinator
from shardx.distributed.local_cluster import LocalCluster


def test_cluster_with_real_processes(tmp_path):
    docs = [Document(f"doc/{i} é?", f"shared word{i % 7} " + "extra " * (i % 5),
                     {"number": i}) for i in range(40)]
    engine = SearchEngine()
    for doc in docs:
        engine.add(doc)

    async def run(cluster):
        coordinator = Coordinator(
            [HttpShardClient(url) for url in cluster.urls], timeout=10)
        await asyncio.gather(*[coordinator.index_document(d) for d in docs])
        assert await coordinator.check_health() == {0: "up", 1: "up", 2: "up"}

        # same results as one engine, also after going through HTTP
        for query in ["shared", "word1 extra", '"shared word2"', "NOT extra"]:
            response = await coordinator.search(query, k=15)
            assert response.results == engine.search(query, k=15)

        assert await coordinator.get_document(docs[3].doc_id) == docs[3]
        assert await coordinator.get_document("missing") is None

        # the shard itself should also refuse bad requests
        with pytest.raises(ShardError, match="400"):
            await coordinator.clients[0].query_stats("(broken")

        await coordinator.save()
        new_id = next(f"new-{i}" for i in range(100)
                    if coordinator.router.route(f"new-{i}") == 1)
        new_doc = Document(new_id, "not in snapshot")
        await coordinator.index_document(new_doc)
        engine.add(new_doc)

        # stop one shard
        cluster.kill_shard(1)
        response = await coordinator.search("shared", k=100)
        assert list(response.failed_shards) == [1]
        assert 0 < len(response.results) < 40
        with pytest.raises(ShardError):
            await coordinator.index_document(Document(new_id, "text"))

        # start it again, everything should be back, also what came after save
        cluster.start_shard(1)
        cluster.wait_for_shard(1)
        response = await coordinator.search("shared", k=100)
        assert not response.partial
        assert response.results == engine.search("shared", k=100)
        assert await coordinator.get_document(new_id) == new_doc
        await coordinator.close()

    with LocalCluster(tmp_path) as cluster:
        asyncio.run(run(cluster))
