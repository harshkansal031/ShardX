import time
from contextlib import asynccontextmanager
from dataclasses import asdict
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import FileResponse, JSONResponse

from shardx.api.manager import IndexManager, IndexNotFound
from shardx.api.schemas import (
    CreateIndexBody, DocumentBody, DocumentsBody, SearchBody)
from shardx.core.document import Document
from shardx.distributed.client import ShardError
from shardx.utils.metrics import Metrics


def create_app(data_path):
    manager = IndexManager(data_path)
    metrics = Metrics()

    @asynccontextmanager
    async def lifespan(app):
        await manager.open_all()
        yield
        await manager.close()

    app = FastAPI(title="ShardX", lifespan=lifespan)

    def error_handler(status):
        async def handle(request, error):
            return JSONResponse({"error": str(error)}, status_code=status)
        return handle

    app.add_exception_handler(ValueError, error_handler(400))
    app.add_exception_handler(IndexNotFound, error_handler(404))
    app.add_exception_handler(ShardError, error_handler(503))

    @app.get("/", include_in_schema=False)
    async def page():
        return FileResponse(Path(__file__).parent / "index.html")

    @app.get("/health")
    async def health():
        shards = {}
        for name, index in manager.indexes.items():
            shards[name] = await index.coordinator.check_health()
        all_up = not manager.broken and all(
            status == "up" for index in shards.values()
            for status in index.values())
        return {"status": "ok" if all_up else "degraded", "shards": shards,
                "broken": manager.broken}

    @app.get("/metrics")
    async def get_metrics():
        return {
            "requests": metrics.summary(),
            "caches": {name: index.coordinator.cache.stats()
                       for name, index in manager.indexes.items()},
        }

    @app.get("/indexes")
    async def list_indexes():
        return {"indexes": sorted(manager.indexes)}

    @app.post("/indexes", status_code=201)
    async def create_index(body: CreateIndexBody):
        await manager.create(body.name, body.shards, body.replicas)
        return {"name": body.name, "shards": body.shards,
                "replicas": body.replicas}

    @app.get("/indexes/{name}/stats")
    async def stats(name: str):
        return await manager.get(name).coordinator.get_stats()

    @app.put("/indexes/{name}/documents/{doc_id:path}")
    async def put_document(name: str, doc_id: str, body: DocumentBody):
        index = manager.get(name)
        doc = Document(doc_id, body.text, body.metadata)
        with metrics.measure("index"):
            await index.coordinator.index_document(doc)
        return {"id": doc_id, "indexed": True}

    @app.post("/indexes/{name}/documents")
    async def put_documents(name: str, body: DocumentsBody):
        index = manager.get(name)
        docs = [Document(d.id, d.text, d.metadata) for d in body.documents]
        with metrics.measure("batch_index"):
            await index.coordinator.index_documents(docs)
        return {"indexed": len(docs)}

    @app.get("/indexes/{name}/documents/{doc_id:path}")
    async def get_document(name: str, doc_id: str):
        doc = await manager.get(name).coordinator.get_document(doc_id)
        if doc is None:
            return JSONResponse(
                {"error": f"there is no document {doc_id}"}, status_code=404)
        return {"id": doc.doc_id, "text": doc.text, "metadata": doc.metadata}

    @app.delete("/indexes/{name}/documents/{doc_id:path}")
    async def delete_document(name: str, doc_id: str):
        index = manager.get(name)
        with metrics.measure("delete"):
            deleted = await index.coordinator.delete_document(doc_id)
        return {"id": doc_id, "deleted": deleted}

    @app.post("/indexes/{name}/search")
    async def search(name: str, body: SearchBody):
        index = manager.get(name)
        start = time.perf_counter()
        with metrics.measure("search"):
            response = await index.coordinator.search(
                body.query, body.k, body.allow_partial)
        return {
            "results": [asdict(result) for result in response.results],
            "partial": response.partial,
            "failed_shards": response.failed_shards,
            "cached": response.cached,
            "took_ms": (time.perf_counter() - start) * 1000,
        }

    @app.post("/indexes/{name}/commit")
    async def commit(name: str):
        await manager.get(name).coordinator.save()
        return {"saved": True}

    # for when a process has stopped

    @app.get("/indexes/{name}/shards")
    async def shards(name: str):
        return {"shards": await manager.get(name).shards()}

    @app.post("/indexes/{name}/repair")
    async def repair(name: str):
        started = await manager.get(name).repair()
        return {"started": [{"shard": s, "copy": c} for s, c in started]}

    @app.post("/indexes/{name}/shards/{shard_id}/promote")
    async def promote(name: str, shard_id: int):
        await manager.get(name).promote(shard_id)
        return {"promoted": True}

    return app
