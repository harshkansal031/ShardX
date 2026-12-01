"""Starts 3 shards with replicas, adds some documents and searches them."""

import asyncio
import tempfile

from shardx.core.document import Document
from shardx.distributed.coordinator import Coordinator
from shardx.distributed.local_cluster import LocalCluster

TEXTS = [
    "A search engine finds documents",
    "An inverted index maps each term to its documents",
    "Distributed systems have many machines",
    "A distributed search engine splits its index into shards",
    "A car engine needs oil",
    "Shards can fail at any time",
]

QUERIES = ["search engine", '"search engine" AND distributed',
           "engine NOT car", "shard*"]


async def run(cluster):
    coordinator = Coordinator(cluster.make_clients())
    for i, text in enumerate(TEXTS):
        await coordinator.index_document(Document(f"doc-{i}", text))

    for query in QUERIES:
        print(f"\n{query}")
        response = await coordinator.search(query, k=3)
        for result in response.results:
            print(f"  {result.score:.3f}  {result.doc_id}  {result.text}")

    print("\nstopping the primary of shard 0")
    cluster.kill_shard(0)
    response = await coordinator.search("engine")
    print(f"found {len(response.results)}, partial: {response.partial}")

    print("stopping its replica too")
    cluster.kill_shard(0, copy=1)
    response = await coordinator.search("engine")
    print(f"found {len(response.results)}, partial: {response.partial}")
    await coordinator.close()


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as folder:
        with LocalCluster(folder, replicas=True) as cluster:
            asyncio.run(run(cluster))
