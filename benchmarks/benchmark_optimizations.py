"""Compares each optimization with the simple way of doing the same."""

import asyncio
import statistics
import tempfile
from pathlib import Path

from common import make_documents, make_queries, save_results, timed

from shardx.core.engine import SearchEngine
from shardx.distributed.client import LocalShardClient
from shardx.distributed.coordinator import Coordinator
from shardx.distributed.shard import Shard
from shardx.utils.cache import QueryCache

RUNS = 5


def compare(before, after):
    """Run both a few times and return the median in milliseconds."""
    before_times, after_times = [], []
    before(), after()  # warm up
    for _ in range(RUNS):
        before_times.append(timed(before))
        after_times.append(timed(after))
    before_ms = statistics.median(before_times) * 1000
    after_ms = statistics.median(after_times) * 1000
    return {"before_ms": round(before_ms, 3), "after_ms": round(after_ms, 3),
            "times_faster": round(before_ms / after_ms, 1)}


def prefix_search(engine):
    prefixes = [f"w{i}" for i in range(100, 200)]

    def scan():
        for prefix in prefixes:
            result = set()
            for term, docs in engine.index.postings.items():
                if term.startswith(prefix):
                    result.update(docs)

    def use_sorted_terms():
        for prefix in prefixes:
            engine.index.docs_with_prefix(prefix)

    return compare(scan, use_sorted_terms)


def prefix_search_after_new_term(engine):
    """The worst case: the terms have to be sorted again every time."""
    def scan():
        for term in engine.index.postings:
            term.startswith("w1234")

    def sort_again():
        engine.index.sorted_terms = None
        engine.index.docs_with_prefix("w1234")

    return compare(scan, sort_again)


def indexing(docs, folder):
    count = 0

    def add(size):
        nonlocal count
        count += 1
        shard = Shard(0, 1, folder / f"batch-{count}")
        for i in range(0, len(docs), size):
            shard.index_documents(docs[i:i + size])
        shard.close()

    return compare(lambda: add(1), lambda: add(100))


def cache(docs, folder):
    shards = [Shard(i, 3, folder / f"cache-{i}") for i in range(3)]
    clients = [LocalShardClient(shard) for shard in shards]
    without = Coordinator(clients)
    cached = Coordinator(clients, cache=QueryCache())
    queries = make_queries(100)

    async def search(coordinator):
        for query in queries:
            await coordinator.search(query)

    asyncio.run(without.index_documents(docs))
    result = compare(lambda: asyncio.run(search(without)),
                     lambda: asyncio.run(search(cached)))
    for shard in shards:
        shard.close()
    return result


def main():
    docs = make_documents(10000)
    engine = SearchEngine()
    for doc in docs:
        engine.add(doc)

    with tempfile.TemporaryDirectory() as folder:
        folder = Path(folder)
        save_results("optimizations", {
            "documents": len(docs),
            "runs": RUNS,
            "100 prefix searches": prefix_search(engine),
            "1 prefix search after a new term":
                prefix_search_after_new_term(engine),
            "index 500 documents, one by one or per 100":
                indexing(docs[:500], folder),
            "100 repeated queries on 3 shards, without or with cache":
                cache(docs, folder),
        })


if __name__ == "__main__":
    main()
