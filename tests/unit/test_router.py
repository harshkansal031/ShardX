import pytest

from shardx.distributed.registry import ShardRegistry
from shardx.distributed.router import ShardRouter
from shardx.utils.hashing import stable_hash


def test_hash_never_changes():
    # if these change, saved documents can't be found anymore
    assert stable_hash("doc-1") == 13478797910862173401
    assert stable_hash("हिन्दी") == 11374705828903245365


def test_documents_are_spread_evenly():
    router = ShardRouter(3)
    counts = [0, 0, 0]
    for i in range(9000):
        counts[router.route(f"doc-{i}")] += 1
    assert all(2700 < count < 3300 for count in counts)


def test_invalid_shard_count():
    with pytest.raises(ValueError):
        ShardRouter(0)


def test_registry():
    registry = ShardRegistry()
    registry.register(1, "http://localhost:9001")
    registry.register(0, "http://localhost:9000", {"zone": "a"})
    assert [shard.shard_id for shard in registry.all()] == [0, 1]
    assert registry.get(1).status == "unknown"
    registry.set_status(1, "down")
    assert registry.get(1).status == "down"

    with pytest.raises(ValueError):
        registry.register(1)
    with pytest.raises(ValueError):
        registry.set_status(1, "broken")
