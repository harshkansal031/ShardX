import pytest

from shardx.utils.cache import QueryCache
from shardx.utils.metrics import Metrics, percentile


def test_cache():
    cache = QueryCache(max_size=2)
    assert cache.get("a") is None
    cache.put("a", 1)
    cache.put("b", 2)
    assert cache.get("a") == 1
    cache.put("c", 3)  # b was not used for the longest time
    assert cache.get("b") is None
    assert cache.get("a") == 1
    assert cache.get("c") == 3
    assert cache.stats() == {"size": 2, "hits": 3, "misses": 2, "hit_rate": 0.6}


def test_cache_expires():
    cache = QueryCache(max_age=0)
    cache.put("a", 1)
    assert cache.get("a") is None
    assert cache.stats()["size"] == 0


def test_percentile():
    values = list(range(100, 0, -1))
    assert percentile(values, 50) == 50
    assert percentile(values, 99) == 99
    assert percentile(values, 100) == 100
    assert percentile([7], 50) == 7
    assert percentile([], 50) == 0


def test_metrics():
    metrics = Metrics()
    with metrics.measure("search"):
        pass
    with pytest.raises(ValueError):
        with metrics.measure("search"):
            raise ValueError
    summary = metrics.summary()["search"]
    assert summary["count"] == 2
    assert summary["errors"] == 1
    assert 0 <= summary["p50_ms"] <= summary["p99_ms"]
