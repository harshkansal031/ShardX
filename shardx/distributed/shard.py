import json
from pathlib import Path

from shardx.core.engine import SearchEngine
from shardx.distributed.router import ShardRouter
from shardx.storage.files import StorageError, replace_file, to_json
from shardx.storage.index_store import IndexStore


class Shard:
    """One part of the collection, with its own index and storage."""

    def __init__(self, shard_id, shard_count, path, **settings):
        self.router = ShardRouter(shard_count)
        if not 0 <= shard_id < shard_count:
            raise ValueError(f"shard id must be from 0 to {shard_count - 1}")
        self.shard_id = shard_id
        self.path = Path(path)
        self.store = IndexStore(path)
        self.check_identity()

        if self.store.exists():
            self.load()
            self.check_settings(settings)
        else:
            self.engine = self.store.create(**settings)

    def check_identity(self):
        # with a different shard count documents would be routed to the
        # wrong shards, so don't allow opening the data that way
        identity = {
            "shard_id": self.shard_id,
            "shard_count": self.router.shard_count,
        }
        path = self.path / "shard.json"
        if path.exists():
            try:
                saved = json.loads(path.read_bytes())
            except ValueError as error:
                raise StorageError(f"{path} is corrupt") from error
            if saved != identity:
                raise StorageError(f"{self.path} belongs to {saved}")
        elif self.store.exists():
            raise StorageError(f"{path} is missing")
        else:
            self.path.mkdir(parents=True, exist_ok=True)
            replace_file(path, to_json(identity))

    def check_settings(self, settings):
        # changing these would not match the terms that are already indexed
        saved = self.engine.settings()
        wanted = SearchEngine(**settings).settings()
        for name in settings:
            if saved[name] != wanted[name]:
                raise StorageError(
                    f"the saved index has {name} = {saved[name]}")

    def index_document(self, doc):
        """Add a document, or replace it if the id already exists."""
        owner = self.router.route(doc.doc_id)
        if owner != self.shard_id:
            raise ValueError(f"document {doc.doc_id} belongs to shard {owner}")
        self.engine.update(doc)

    def delete_document(self, doc_id):
        return self.engine.delete(doc_id)

    def get_document(self, doc_id):
        return self.engine.get(doc_id)

    def query_stats(self, query):
        return self.engine.query_stats(query)

    def search(self, query, k=10, stats=None):
        return self.engine.search(query, k, stats)

    def get_stats(self):
        return {"shard_id": self.shard_id, **self.engine.index.stats()}

    def save(self):
        self.store.save(self.engine)

    def load(self):
        """Go back to the last saved version."""
        self.engine = self.store.load()

    def health(self):
        return {
            "shard_id": self.shard_id,
            "shard_count": self.router.shard_count,
            "status": "up",
        }
