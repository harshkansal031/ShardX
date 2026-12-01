import asyncio
import time
from dataclasses import dataclass, field

from shardx.core.analyzer import Analyzer
from shardx.core.query_parser import parse_query
from shardx.distributed.client import ShardError
from shardx.distributed.merger import merge_results
from shardx.distributed.registry import ShardRegistry
from shardx.distributed.router import ShardRouter


@dataclass
class SearchResponse:
    results: list
    failed_shards: dict = field(default_factory=dict)  # shard id -> reason
    shard_times: dict = field(default_factory=dict)    # shard id -> seconds

    @property
    def partial(self):
        return bool(self.failed_shards)


def add_stats(all_stats):
    """Add up the stats of the shards to get stats for all documents."""
    total = {"doc_count": 0, "total_tokens": 0, "doc_freqs": {}}
    for stats in all_stats:
        total["doc_count"] += stats["doc_count"]
        total["total_tokens"] += stats["total_tokens"]
        for term, count in stats["doc_freqs"].items():
            total["doc_freqs"][term] = total["doc_freqs"].get(term, 0) + count
    return total


class Coordinator:
    """Sends each request to the right shards and combines the answers."""

    def __init__(self, clients, timeout=2.0, save_timeout=60.0):
        # clients must be in order of shard id
        self.clients = clients
        self.router = ShardRouter(len(clients))
        self.timeout = timeout
        self.save_timeout = save_timeout
        self.registry = ShardRegistry()
        for shard_id, client in enumerate(clients):
            self.registry.register(shard_id, client.url)

    async def call(self, shard_id, method, *args, timeout=None):
        function = getattr(self.clients[shard_id], method)
        try:
            answer = await asyncio.wait_for(
                function(*args), timeout or self.timeout)
        except asyncio.TimeoutError:
            self.registry.set_status(shard_id, "down")
            raise ShardError(f"shard {shard_id} timed out") from None
        except ShardError:
            self.registry.set_status(shard_id, "down")
            raise
        self.registry.set_status(shard_id, "up")
        return answer

    async def call_many(self, shard_ids, method, *args, timeout=None):
        """Call shards at the same time.

        Returns three dicts by shard id: answers, errors and times.
        """
        answers, errors, times = {}, {}, {}

        async def call_one(shard_id):
            start = time.perf_counter()
            try:
                answers[shard_id] = await self.call(
                    shard_id, method, *args, timeout=timeout)
            except ShardError as error:
                errors[shard_id] = str(error)
            times[shard_id] = time.perf_counter() - start

        await asyncio.gather(*[call_one(shard_id) for shard_id in shard_ids])
        return answers, errors, times

    async def search(self, query, k=10, allow_partial=True):
        if k < 1:
            raise ValueError("k must be at least 1")
        # find mistakes in the query before bothering the shards. They parse
        # it again themselves because they know the stop words.
        if parse_query(query, Analyzer()) is None:
            return SearchResponse([])

        # round 1: get the numbers for scoring from every shard. If each shard
        # only used its own, the scores couldn't be compared.
        shard_ids = range(len(self.clients))
        answers, failed, times = await self.call_many(
            shard_ids, "query_stats", query)
        self.check_failures(failed, allow_partial)
        stats = add_stats(answers.values())

        # round 2: the real search, without the shards that already failed
        answers, errors, search_times = await self.call_many(
            answers, "search", query, k, stats)
        failed.update(errors)
        self.check_failures(failed, allow_partial)
        for shard_id, seconds in search_times.items():
            times[shard_id] += seconds

        results = merge_results(answers.values(), k)
        return SearchResponse(results, failed, times)

    def check_failures(self, failed, allow_partial):
        if failed and (not allow_partial or len(failed) == len(self.clients)):
            raise ShardError(f"search failed: {failed}")

    # If one of these times out we can't know if the shard still did it.
    # Trying again is safe, doing them twice has the same result.

    async def index_document(self, doc):
        await self.call(self.router.route(doc.doc_id), "index_documents", [doc])

    async def delete_document(self, doc_id):
        return await self.call(
            self.router.route(doc_id), "delete_document", doc_id)

    async def get_document(self, doc_id):
        return await self.call(
            self.router.route(doc_id), "get_document", doc_id)

    async def save(self):
        _, errors, _ = await self.call_many(
            range(len(self.clients)), "save", timeout=self.save_timeout)
        if errors:
            raise ShardError(f"some shards were not saved: {errors}")

    async def check_health(self):
        """Ask every shard if it's working and return the statuses."""
        answers, _, _ = await self.call_many(
            range(len(self.clients)), "health")
        for shard_id, answer in answers.items():
            # the url could belong to a different shard by mistake
            if (answer["shard_id"] != shard_id
                    or answer["shard_count"] != len(self.clients)):
                self.registry.set_status(shard_id, "down")
        return {shard.shard_id: shard.status for shard in self.registry.all()}

    async def close(self):
        for client in self.clients:
            await client.close()
