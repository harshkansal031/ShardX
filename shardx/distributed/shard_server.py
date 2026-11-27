"""Runs one shard as a process.

python -m shardx.distributed.shard_server --id 0 --count 3 --port 9000 --data data/shard-0
"""

import argparse
from dataclasses import asdict

import uvicorn
from fastapi import FastAPI
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from shardx.core.document import Document
from shardx.distributed.shard import Shard


class DocumentBody(BaseModel):
    doc_id: str
    text: str
    metadata: dict = {}


class QueryBody(BaseModel):
    query: str


class SearchBody(BaseModel):
    query: str
    k: int = 10
    stats: dict | None = None


def create_app(shard):
    app = FastAPI(title=f"ShardX shard {shard.shard_id}")

    @app.exception_handler(ValueError)
    async def bad_request(request, error):
        return JSONResponse({"error": str(error)}, status_code=400)

    # These are all "async def" on purpose. FastAPI would run normal functions
    # in several threads, and the index can't handle that. This way only one
    # request uses the index at a time.

    @app.get("/health")
    async def health():
        return shard.health()

    @app.get("/stats")
    async def stats():
        return shard.get_stats()

    @app.put("/document")
    async def index_document(body: DocumentBody):
        shard.index_document(Document(body.doc_id, body.text, body.metadata))
        return {"indexed": True}

    @app.get("/document")
    async def get_document(doc_id: str):
        doc = shard.get_document(doc_id)
        return asdict(doc) if doc else None

    @app.delete("/document")
    async def delete_document(doc_id: str):
        return {"deleted": shard.delete_document(doc_id)}

    @app.post("/query-stats")
    async def query_stats(body: QueryBody):
        return shard.query_stats(body.query)

    @app.post("/search")
    async def search(body: SearchBody):
        results = shard.search(body.query, body.k, body.stats)
        return [asdict(result) for result in results]

    @app.post("/save")
    async def save():
        shard.save()
        return {"saved": True}

    return app


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--id", type=int, required=True)
    parser.add_argument("--count", type=int, required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--data", required=True)
    args = parser.parse_args()

    shard = Shard(args.id, args.count, args.data)
    # only reachable from this computer, there is no login
    uvicorn.run(create_app(shard), host="127.0.0.1", port=args.port,
                log_level="warning")


if __name__ == "__main__":
    main()
