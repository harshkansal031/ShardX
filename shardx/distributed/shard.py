import json
from pathlib import Path

from shardx.core.document import Document
from shardx.core.engine import SearchEngine
from shardx.distributed.router import ShardRouter
from shardx.storage.files import (
    FolderLock, StorageError, replace_file, to_json)
from shardx.storage.index_store import IndexStore
from shardx.storage.wal import WriteAheadLog


class Shard:
    """One part of the collection, with its own index and storage.

    Every change is written to a log before it is applied. After a crash the
    shard loads the last snapshot and repeats the changes from the log.
    """

    def __init__(self, shard_id, shard_count, path, snapshot_every=10000,
                 lock_wait=5.0, **settings):
        self.router = ShardRouter(shard_count)
        if not 0 <= shard_id < shard_count:
            raise ValueError(f"shard id must be from 0 to {shard_count - 1}")
        self.shard_id = shard_id
        self.path = Path(path)
        self.snapshot_every = snapshot_every
        self.term = 0  # goes up when another copy takes over, see replication
        self.log = None

        self.path.mkdir(parents=True, exist_ok=True)
        self.lock = FolderLock(self.path / "lock", lock_wait)
        try:
            self.store = IndexStore(path)
            self.check_identity()
            if not self.store.exists():
                self.store.create(**settings)
            self.log = WriteAheadLog(self.path / "wal.log")
            self.load()
            self.check_settings(settings)
        except BaseException:
            self.close()
            raise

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
            replace_file(path, to_json(identity))

    def check_settings(self, settings):
        # changing these would not match the terms that are already indexed
        saved = self.engine.settings()
        wanted = SearchEngine(**settings).settings()
        for name in settings:
            if saved[name] != wanted[name]:
                raise StorageError(
                    f"the saved index has {name} = {saved[name]}")

    def load(self):
        """Load the last snapshot and repeat the changes made after it."""
        self.engine = self.store.load()
        self.snapshot_seq = self.engine.last_seq
        self.snapshot_term = self.engine.last_term
        for record in self.log.read():
            # we can crash after saving but before clearing the log, then
            # the log still has changes that are already in the snapshot
            if record["seq"] <= self.engine.last_seq:
                continue
            if record["seq"] != self.engine.last_seq + 1:
                raise StorageError("changes are missing from the log")
            self.apply(record)

    def save(self):
        """Save a snapshot, after that the log isn't needed anymore."""
        self.store.save(self.engine)
        self.snapshot_seq = self.engine.last_seq
        self.snapshot_term = self.engine.last_term
        self.log.clear()

    def write(self, changes):
        """Log and apply changes, and return them as numbered records."""
        first = self.engine.last_seq + 1
        records = [{"seq": first + i, "term": self.term, **change}
                   for i, change in enumerate(changes)]
        self.write_records(records)
        return records

    def write_records(self, records):
        # the log has to be first, a change that isn't logged can get lost
        self.log.append(records)
        for record in records:
            self.apply(record)
        if self.log.count >= self.snapshot_every:
            self.save()

    def apply(self, record):
        if record["op"] == "index":
            self.engine.update(Document(
                record["doc_id"], record["text"], record["metadata"]))
        elif record["op"] == "delete":
            self.engine.delete(record["doc_id"])
        else:
            raise StorageError(f"unknown change in the log: {record['op']}")
        self.engine.last_seq = record["seq"]
        self.engine.last_term = record["term"]

    def records_after(self, seq, term):
        """Return the changes after this one, or None if we can't.

        That happens if the change is older than our log, or if we have a
        different change with the same number.
        """
        last = self.engine
        if (seq, term) == (last.last_seq, last.last_term):
            return []
        records = [r for r in self.log.read() if r["seq"] > self.snapshot_seq]
        if (seq, term) == (self.snapshot_seq, self.snapshot_term):
            return records
        for i, record in enumerate(records):
            if (seq, term) == (record["seq"], record["term"]):
                return records[i + 1:]
        return None

    def install(self, engine):
        """Replace everything in this shard."""
        # the log belongs to the old data so it has to go first
        self.log.clear()
        self.store.save(engine)
        self.load()

    def index_changes(self, docs):
        """Turn documents into changes, and check that they belong here."""
        changes = []
        for doc in docs:
            owner = self.router.route(doc.doc_id)
            if owner != self.shard_id:
                raise ValueError(
                    f"document {doc.doc_id} belongs to shard {owner}")
            changes.append({
                "op": "index", "doc_id": doc.doc_id,
                "text": doc.text, "metadata": doc.metadata})
        return changes

    def index_documents(self, docs):
        """Add documents, or replace the ones that already exist.

        Doing many at once is faster because the log is written only once.
        """
        self.write(self.index_changes(docs))

    def index_document(self, doc):
        self.index_documents([doc])

    def delete_document(self, doc_id):
        if self.engine.get(doc_id) is None:
            return False
        self.write([{"op": "delete", "doc_id": doc_id}])
        return True

    def get_document(self, doc_id):
        return self.engine.get(doc_id)

    def query_stats(self, query):
        return self.engine.query_stats(query)

    def search(self, query, k=10, stats=None):
        return self.engine.search(query, k, stats)

    def get_stats(self):
        return {"shard_id": self.shard_id, **self.engine.index.stats()}

    def health(self):
        return {
            "shard_id": self.shard_id,
            "shard_count": self.router.shard_count,
            "status": "up",
        }

    def close(self):
        if self.log:
            self.log.close()
        self.lock.release()
