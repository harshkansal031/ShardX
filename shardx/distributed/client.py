import asyncio
import time
from dataclasses import asdict

import httpx

from shardx.core.document import Document
from shardx.core.result import SearchResult


class ShardError(Exception):
    """A shard didn't answer or gave an error."""


class LocalShardClient:
    """Talks to a shard in the same process."""

    url = ""

    def __init__(self, shard):
        self.shard = shard

    async def index_documents(self, docs):
        self.shard.index_documents(docs)

    async def delete_document(self, doc_id):
        return self.shard.delete_document(doc_id)

    async def get_document(self, doc_id):
        return self.shard.get_document(doc_id)

    async def query_stats(self, query):
        return self.shard.query_stats(query)

    async def search(self, query, k, stats):
        return self.shard.search(query, k, stats)

    async def get_stats(self):
        return self.shard.get_stats()

    async def save(self):
        self.shard.save()

    async def health(self):
        return self.shard.health()

    async def close(self):
        pass


class HttpShardClient:
    """Talks to a shard running in another process."""

    def __init__(self, url):
        self.url = url
        # the coordinator already has a timeout, so it's turned off here.
        # trust_env=False stops it from using a system proxy.
        self.http = httpx.AsyncClient(
            base_url=url, timeout=None, trust_env=False)

    async def request(self, method, path, **kwargs):
        try:
            response = await self.http.request(method, path, **kwargs)
        except httpx.HTTPError as error:
            raise ShardError(f"can't reach {self.url}: {error!r}") from error
        if response.status_code != 200:
            raise ShardError(
                f"{self.url} answered {response.status_code}: {response.text}")
        return response.json()

    async def index_documents(self, docs):
        await self.request("PUT", "/documents", json={
            "documents": [asdict(doc) for doc in docs]})

    # the id is a parameter and not part of the path because it can have a /
    async def delete_document(self, doc_id):
        data = await self.request(
            "DELETE", "/document", params={"doc_id": doc_id})
        return data["deleted"]

    async def get_document(self, doc_id):
        data = await self.request("GET", "/document", params={"doc_id": doc_id})
        return Document(**data) if data else None

    async def query_stats(self, query):
        return await self.request("POST", "/query-stats", json={"query": query})

    async def search(self, query, k, stats):
        data = await self.request(
            "POST", "/search", json={"query": query, "k": k, "stats": stats})
        return [SearchResult(**result) for result in data]

    async def get_stats(self):
        return await self.request("GET", "/stats")

    async def save(self):
        await self.request("POST", "/save")

    async def health(self):
        return await self.request("GET", "/health")

    # these are used for replication

    async def status(self):
        return await self.request("GET", "/status")

    async def replicate(self, term, records, synced):
        data = await self.request("POST", "/replicate", json={
            "term": term, "records": records, "synced": synced})
        return data["last_seq"]

    async def install(self, term, data):
        data = await self.request(
            "POST", "/install", json={"term": term, "data": data})
        return data["last_seq"]

    async def close(self):
        await self.http.aclose()


class ReplicatedClient:
    """Talks to a shard that has a replica.

    Changes always go to the primary. Reading uses the replica if the primary
    doesn't answer.
    """

    def __init__(self, primary, replica, timeout=0.9, retry_after=5.0):
        # the timeout has to be less than half of the coordinator's timeout,
        # so there is time to try both
        self.primary = primary
        self.replica = replica
        self.timeout = timeout
        self.retry_after = retry_after
        self.primary_failed_at = None

    @property
    def url(self):
        return self.primary.url

    def switch(self):
        """Use after the replica was promoted."""
        self.primary, self.replica = self.replica, self.primary
        self.primary_failed_at = None

    async def read(self, method, *args):
        clients = [self.primary, self.replica]
        # don't wait for a primary that failed a moment ago
        if (self.primary_failed_at is not None and
                time.monotonic() - self.primary_failed_at < self.retry_after):
            clients.reverse()

        errors = []
        for client in clients:
            try:
                answer = await asyncio.wait_for(
                    getattr(client, method)(*args), self.timeout)
            except (ShardError, asyncio.TimeoutError) as error:
                errors.append(repr(error))
                if client is self.primary:
                    self.primary_failed_at = time.monotonic()
            else:
                if client is self.primary:
                    self.primary_failed_at = None
                return answer
        raise ShardError(f"both copies failed: {errors}")

    async def get_document(self, doc_id):
        return await self.read("get_document", doc_id)

    async def query_stats(self, query):
        return await self.read("query_stats", query)

    async def search(self, query, k, stats):
        return await self.read("search", query, k, stats)

    async def get_stats(self):
        return await self.read("get_stats")

    async def health(self):
        return await self.read("health")

    async def index_documents(self, docs):
        await self.primary.index_documents(docs)

    async def delete_document(self, doc_id):
        return await self.primary.delete_document(doc_id)

    async def save(self):
        await self.primary.save()
        await self.replica.save()

    async def close(self):
        await self.primary.close()
        await self.replica.close()
