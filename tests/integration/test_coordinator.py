import asyncio
import random

import pytest

from shardx.core.document import Document
from shardx.core.engine import SearchEngine
from shardx.core.query_parser import QueryError
from shardx.distributed.client import LocalShardClient, ShardError
from shardx.distributed.coordinator import Coordinator
from shardx.distributed.shard import Shard

WORDS = ["cat", "car", "dog", "door", "fish", "bird", "tree"]
QUERIES = [
    "cat", "cat dog bird", "cat AND dog", "cat NOT dog", "NOT cat",
    '"cat dog"', "ca*", "do* fish", "(cat OR fish) AND NOT (dog bird)",
    "missing", "cat missing", "",
]


class FailingClient(LocalShardClient):
    fail_on = ("query_stats", "search", "index_documents", "save", "health")

    def __getattribute__(self, name):
        if name in type(self).fail_on:
            async def fail(*args):
                raise ShardError("broken")
            return fail
        return super().__getattribute__(name)


class FailsInSecondRound(FailingClient):
    fail_on = ("search",)


class SlowClient(LocalShardClient):
    cancelled = False

    async def query_stats(self, query):
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            self.cancelled = True
            raise


def fill(coordinator, count=200):
    """Put the same random documents in the shards and in one engine."""
    rng = random.Random(5)
    engine = SearchEngine()

    async def add():
        for i in range(count):
            # the lengths and words differ a lot, so the scores do too
            words = rng.choices(WORDS, [30, 10, 8, 4, 2, 1, 1], k=rng.randrange(20))
            doc = Document(f"doc-{i}", " ".join(words), {"number": i})
            engine.add(doc)
            await coordinator.index_document(doc)

    asyncio.run(add())
    return engine


@pytest.fixture
def shards(tmp_path):
    shards = [Shard(i, 3, tmp_path / str(i)) for i in range(3)]
    yield shards
    for shard in shards:
        shard.close()


@pytest.fixture
def coordinator(shards):
    return Coordinator([LocalShardClient(shard) for shard in shards])


def test_same_results_as_single_engine(coordinator):
    engine = fill(coordinator)
    for query in QUERIES:
        for k in (1, 10, 1000):
            response = asyncio.run(coordinator.search(query, k))
            # this compares ids, order, documents and exact scores
            assert response.results == engine.search(query, k), query
            assert not response.partial


def test_local_scores_would_be_wrong(shards, coordinator):
    # shows why the first round is needed
    engine = fill(coordinator)
    local = {r.doc_id: r.score for s in shards for r in s.search("bird", 1000)}
    real = {r.doc_id: r.score for r in engine.search("bird", 1000)}
    assert local.keys() == real.keys()
    assert local != real


def test_documents(coordinator):
    async def run():
        doc = Document("a/b?c=1", "hello", {"x": 1})
        await coordinator.index_document(doc)
        assert await coordinator.get_document("a/b?c=1") == doc
        assert await coordinator.delete_document("a/b?c=1") is True
        assert await coordinator.delete_document("a/b?c=1") is False
        assert await coordinator.get_document("a/b?c=1") is None
    asyncio.run(run())


def test_bad_requests(coordinator):
    with pytest.raises(QueryError):
        asyncio.run(coordinator.search("(cat"))
    with pytest.raises(ValueError):
        asyncio.run(coordinator.search("cat", k=0))


@pytest.mark.parametrize("client_type", [FailingClient, FailsInSecondRound])
def test_failed_shard_gives_partial_results(shards, coordinator, client_type):
    fill(coordinator)
    coordinator.clients[1] = client_type(shards[1])

    response = asyncio.run(coordinator.search("cat", k=1000))
    assert response.partial
    assert list(response.failed_shards) == [1]
    found = {r.doc_id for r in response.results}
    expected = {r.doc_id for i in (0, 2) for r in shards[i].search("cat", 1000)}
    assert found == expected
    assert coordinator.registry.get(1).status == "down"
    assert coordinator.registry.get(0).status == "up"

    with pytest.raises(ShardError):
        asyncio.run(coordinator.search("cat", allow_partial=False))


def test_all_shards_failed(shards):
    coordinator = Coordinator([FailingClient(shard) for shard in shards])
    with pytest.raises(ShardError):
        asyncio.run(coordinator.search("cat"))
    with pytest.raises(ShardError):
        asyncio.run(coordinator.save())


def test_slow_shard_times_out(shards, coordinator):
    fill(coordinator)
    slow = SlowClient(shards[2])
    coordinator.clients[2] = slow
    coordinator.timeout = 0.1
    response = asyncio.run(coordinator.search("cat"))
    assert "timed out" in response.failed_shards[2]
    assert response.shard_times[2] >= 0.09
    assert slow.cancelled


def test_cancelling_a_search_stops_the_shard_requests(shards):
    clients = [SlowClient(shard) for shard in shards]

    async def run():
        search = asyncio.create_task(Coordinator(clients).search("cat"))
        await asyncio.sleep(0.05)
        search.cancel()
        with pytest.raises(asyncio.CancelledError):
            await search
    asyncio.run(run())
    assert all(client.cancelled for client in clients)


def test_shards_are_called_at_the_same_time(shards):
    started = []

    class WaitingClient(LocalShardClient):
        async def query_stats(self, query):
            # only continues when all 3 have started, so calling them one
            # by one would time out
            started.append(self)
            while len(started) < 3:
                await asyncio.sleep(0.001)
            return await super().query_stats(query)

    coordinator = Coordinator([WaitingClient(s) for s in shards])
    assert not asyncio.run(coordinator.search("cat")).partial


def test_health_finds_shards_in_wrong_order(shards):
    clients = [LocalShardClient(shards[i]) for i in (0, 2, 1)]
    statuses = asyncio.run(Coordinator(clients).check_health())
    assert statuses == {0: "up", 1: "down", 2: "down"}
