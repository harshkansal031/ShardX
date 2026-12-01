"""Runs one shard as a process.

python -m shardx.distributed.shard_server --id 0 --count 3 --port 9000 --data data/shard-0
"""

import argparse
import asyncio
import os
import sys
import threading
from contextlib import asynccontextmanager
from dataclasses import asdict

import uvicorn
from fastapi import FastAPI
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from shardx.core.document import Document
from shardx.distributed.client import HttpShardClient, ShardError
from shardx.distributed.replication import Node
from shardx.distributed.shard import Shard


class DocumentBody(BaseModel):
    doc_id: str
    text: str
    metadata: dict = {}


class DocumentsBody(BaseModel):
    documents: list[DocumentBody]


class QueryBody(BaseModel):
    query: str


class SearchBody(BaseModel):
    query: str
    k: int = 10
    stats: dict | None = None


class ReplicateBody(BaseModel):
    term: int
    records: list[dict]
    synced: bool


class InstallBody(BaseModel):
    term: int
    data: dict


class PromoteBody(BaseModel):
    replica_url: str


def create_app(node):
    @asynccontextmanager
    async def lifespan(app):
        task = asyncio.create_task(node.keep_synced())
        yield
        task.cancel()
        node.close()

    app = FastAPI(title="ShardX shard", lifespan=lifespan)

    @app.exception_handler(ValueError)
    async def bad_request(request, error):
        return JSONResponse({"error": str(error)}, status_code=400)

    @app.exception_handler(ShardError)
    async def unavailable(request, error):
        return JSONResponse({"error": str(error)}, status_code=503)

    # These are all "async def" on purpose. FastAPI would run normal functions
    # in several threads, and the index can't handle that. This way only one
    # request uses the index at a time.

    @app.get("/health")
    async def health():
        return await node.health()

    @app.get("/status")
    async def status():
        return await node.status()

    @app.get("/stats")
    async def stats():
        return await node.get_stats()

    @app.put("/documents")
    async def index_documents(body: DocumentsBody):
        await node.index_documents([
            Document(doc.doc_id, doc.text, doc.metadata)
            for doc in body.documents])
        return {"indexed": len(body.documents)}

    @app.get("/document")
    async def get_document(doc_id: str):
        doc = await node.get_document(doc_id)
        return asdict(doc) if doc else None

    @app.delete("/document")
    async def delete_document(doc_id: str):
        return {"deleted": await node.delete_document(doc_id)}

    @app.post("/query-stats")
    async def query_stats(body: QueryBody):
        return await node.query_stats(body.query)

    @app.post("/search")
    async def search(body: SearchBody):
        results = await node.search(body.query, body.k, body.stats)
        return [asdict(result) for result in results]

    @app.post("/save")
    async def save():
        await node.save()
        return {"saved": True}

    @app.post("/replicate")
    async def replicate(body: ReplicateBody):
        return {"last_seq": await node.replicate(
            body.term, body.records, body.synced)}

    @app.post("/install")
    async def install(body: InstallBody):
        return {"last_seq": await node.install(body.term, body.data)}

    @app.post("/promote")
    async def promote(body: PromoteBody):
        await node.promote(HttpShardClient(body.replica_url))
        return await node.status()

    return app


def exit_with_parent():
    # the parent holds the other end of stdin, so this returns when it's gone
    sys.stdin.read()
    os._exit(0)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--id", type=int, required=True)
    parser.add_argument("--count", type=int, required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--data", required=True)
    parser.add_argument("--role", choices=["primary", "replica"],
                        default="primary")
    parser.add_argument("--replica-url")
    parser.add_argument("--exit-with-parent", action="store_true")
    args = parser.parse_args()

    if args.exit_with_parent:
        threading.Thread(target=exit_with_parent, daemon=True).start()

    shard = Shard(args.id, args.count, args.data)
    replica = HttpShardClient(args.replica_url) if args.replica_url else None
    node = Node(shard, args.role, replica)
    # only reachable from this computer, there is no login
    uvicorn.run(create_app(node), host="127.0.0.1", port=args.port,
                log_level="warning")


if __name__ == "__main__":
    main()
