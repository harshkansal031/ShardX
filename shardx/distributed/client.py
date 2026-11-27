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

    async def index_document(self, doc):
        self.shard.index_document(doc)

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

    async def index_document(self, doc):
        await self.request("PUT", "/document", json={
            "doc_id": doc.doc_id, "text": doc.text, "metadata": doc.metadata})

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

    async def close(self):
        await self.http.aclose()
