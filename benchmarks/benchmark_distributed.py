"""Measures searching with real shard processes."""

import asyncio
import statistics
import tempfile
import time
from pathlib import Path

from common import make_documents, make_queries, save_results, summarize

from shardx.core.engine import SearchEngine
from shardx.distributed.client import ShardError
from shardx.distributed.coordinator import Coordinator
from shardx.distributed.local_cluster import LocalCluster
from shardx.utils.cache import QueryCache

DOCUMENTS = 20000
QUERIES = 120
RUNS = 3


class SequentialCoordinator(Coordinator):
    """Calls the shards one after another, to compare with parallel."""

    async def call_many(self, shard_ids, method, *args, timeout=None):
        combined = {}, {}, {}
        for shard_id in list(shard_ids):
            answer = await super().call_many(
                [shard_id], method, *args, timeout=timeout)
            for total, part in zip(combined, answer):
                total.update(part)
        return combined


async def run_queries(coordinator, queries, concurrency):
    """Let a number of clients work through the queries."""
    waiting = list(reversed(queries))
    times = []
    errors = partial = 0

    async def client():
        nonlocal errors, partial
        while waiting:
            query = waiting.pop()
            start = time.perf_counter()
            try:
                response = await coordinator.search(query)
                partial += response.partial
            except ShardError:
                errors += 1
            times.append(time.perf_counter() - start)

    start = time.perf_counter()
    await asyncio.gather(*[client() for _ in range(concurrency)])
    return times, time.perf_counter() - start, errors, partial


async def measure(coordinator, queries, concurrency=1, runs=RUNS):
    all_times, throughputs = [], []
    errors = partial = 0
    for _ in range(runs):
        times, total, run_errors, run_partial = await run_queries(
            coordinator, queries, concurrency)
        all_times += times
        throughputs.append(len(queries) / total)
        errors += run_errors
        partial += run_partial
    return {
        "queries_per_second": round(statistics.median(throughputs), 1),
        **summarize(all_times),
        "error_rate": errors / len(all_times),
        "partial_rate": partial / len(all_times),
    }


async def compare_shards(folder, docs, queries, engine):
    results = {}
    for shard_count in (1, 3, 6):
        path = folder / f"shards-{shard_count}"
        with LocalCluster(path, shard_count) as cluster:
            coordinator = Coordinator(
                cluster.make_clients(), timeout=30, cache=None)
            await coordinator.index_documents(docs)

            # check that it's correct before measuring how fast it is
            for query in queries:
                response = await coordinator.search(query)
                assert response.results == engine.search(query), query

            result = {}
            for concurrency in (1, 4, 16):
                result[f"{concurrency} clients"] = await measure(
                    coordinator, queries, concurrency)
            if shard_count == 3:
                sequential = SequentialCoordinator(
                    cluster.make_clients(), timeout=30)
                result["1 client, shards one by one"] = await measure(
                    sequential, queries)
                await sequential.close()

                coordinator.cache = QueryCache()
                result["cold cache"] = await measure(
                    coordinator, queries, runs=1)
                result["warm cache"] = await measure(coordinator, queries)
            results[f"{shard_count} shards"] = result
            await coordinator.close()
    return results


async def measure_failures(folder, docs, queries):
    results = {}
    with LocalCluster(folder / "failures", 3, replicas=True) as cluster:
        coordinator = Coordinator(cluster.make_clients())
        await coordinator.index_documents(docs)
        results["all running"] = await measure(coordinator, queries)
        cluster.kill_shard(0, 0)
        results["one primary stopped"] = await measure(coordinator, queries)
        cluster.kill_shard(0, 1)
        results["primary and replica stopped"] = await measure(
            coordinator, queries[:5], runs=1)

        start = time.perf_counter()
        await asyncio.to_thread(cluster.repair)
        while (await coordinator.search("w0 w1", k=1)).partial:
            await asyncio.sleep(0.05)
        results["seconds_until_complete_after_repair"] = round(
            time.perf_counter() - start, 2)
        await coordinator.close()
    return results


def main():
    docs = make_documents(DOCUMENTS)
    queries = make_queries(QUERIES)
    engine = SearchEngine()
    for doc in docs:
        engine.add(doc)
    for query in queries:
        engine.search(query)  # warm up
    times = []
    for _ in range(RUNS):
        for query in queries:
            start = time.perf_counter()
            engine.search(query)
            times.append(time.perf_counter() - start)

    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as folder:
        folder = Path(folder)
        shards = asyncio.run(compare_shards(folder, docs, queries, engine))
        failures = asyncio.run(measure_failures(folder, docs, queries))
    save_results("distributed", {
        "documents": DOCUMENTS,
        "queries": QUERIES,
        "runs": RUNS,
        "one process without HTTP": summarize(times),
        **shards,
        "failures": failures,
    })


if __name__ == "__main__":
    main()
