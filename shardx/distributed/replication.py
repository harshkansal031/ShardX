import asyncio
import json

from shardx.distributed.client import ShardError
from shardx.storage.files import StorageError, replace_file, to_json
from shardx.storage.index_store import engine_from_data, engine_to_data

BATCH_SIZE = 500


class ReplicationError(ShardError):
    pass


class Node:
    """A shard that is either the primary or the replica.

    The primary confirms a change only when the replica has it on disk too.
    So a synced replica always has every confirmed change.

    The term goes up every time a primary starts or a replica takes over.
    Nodes refuse changes from a lower term, so an old primary can't do any
    damage when it comes back.
    """

    def __init__(self, shard, role="primary", replica=None, timeout=1.0,
                 copy_timeout=60.0):
        self.shard = shard
        self.role = role
        self.replica = replica  # client for the replica, only for a primary
        self.timeout = timeout
        self.copy_timeout = copy_timeout
        self.write_lock = asyncio.Lock()
        self.in_sync = False    # is the replica up to date
        self.replica_seq = 0    # last change the replica confirmed

        self.state_path = shard.path / "state.json"
        self.synced = False     # only for a replica: has all confirmed changes
        if self.state_path.exists():
            state = json.loads(self.state_path.read_bytes())
            shard.term = state["term"]
            self.synced = state["synced"]
            if role == "primary" and not self.synced:
                raise StorageError("this copy is incomplete, it can't be primary")
        if role == "primary":
            shard.term += 1
            self.synced = True
        self.save_state()

    def save_state(self):
        replace_file(self.state_path, to_json(
            {"term": self.shard.term, "synced": self.synced}))

    async def health(self):
        return {**self.shard.health(), "role": self.role}

    async def status(self):
        engine = self.shard.engine
        status = {
            "shard_id": self.shard.shard_id,
            "shard_count": self.shard.router.shard_count,
            "role": self.role,
            "term": self.shard.term,
            "last_seq": engine.last_seq,
            "last_term": engine.last_term,
            "synced": self.synced,
            "settings": engine.settings(),
        }
        if self.role == "primary" and self.replica:
            status["replica_in_sync"] = self.in_sync
            status["replica_lag"] = engine.last_seq - self.replica_seq
        return status

    # reading

    def check_readable(self):
        if not self.synced:
            raise ShardError("this replica is still being filled")

    async def get_document(self, doc_id):
        self.check_readable()
        return self.shard.get_document(doc_id)

    async def query_stats(self, query):
        self.check_readable()
        return self.shard.query_stats(query)

    async def search(self, query, k=10, stats=None):
        self.check_readable()
        return self.shard.search(query, k, stats)

    async def get_stats(self):
        self.check_readable()
        return self.shard.get_stats()

    # writing, only on the primary

    async def index_documents(self, docs):
        changes = self.shard.index_changes(docs)
        async with self.write_lock:
            await self.prepare_write()
            await self.write(changes)

    async def delete_document(self, doc_id):
        async with self.write_lock:
            await self.prepare_write()
            if self.shard.get_document(doc_id) is None:
                return False
            await self.write([{"op": "delete", "doc_id": doc_id}])
            return True

    async def prepare_write(self):
        if self.role != "primary":
            raise ReplicationError("this is a replica, it can't be changed")
        # if the replica can't be reached we stop here, before anything has
        # been changed
        await self.sync()

    async def write(self, changes):
        # stays False if anything goes wrong below
        self.in_sync = False
        records = self.shard.write(changes)
        if self.replica:
            await self.send(records, synced=True)
        self.in_sync = True

    async def save(self):
        async with self.write_lock:
            self.shard.save()

    async def call_replica(self, method, *args, timeout=None):
        try:
            return await asyncio.wait_for(
                getattr(self.replica, method)(*args), timeout or self.timeout)
        except asyncio.TimeoutError:
            raise ReplicationError("the replica timed out") from None
        except ShardError as error:
            raise ReplicationError(f"the replica failed: {error}") from error

    async def send(self, records, synced):
        last_seq = await self.call_replica(
            "replicate", self.shard.term, records, synced)
        if records and last_seq != records[-1]["seq"]:
            raise ReplicationError("the replica has different changes")
        self.replica_seq = last_seq

    async def sync(self):
        """Give the replica everything it has missed."""
        if self.replica is None or self.in_sync:
            return
        status = await self.call_replica("status")
        mine = await self.status()
        for name in ("shard_id", "shard_count"):
            if status[name] != mine[name]:
                raise ReplicationError("the replica belongs to another shard")
        if status["role"] != "replica" or status["term"] > mine["term"]:
            raise ReplicationError("there is a newer primary")

        records = self.shard.records_after(
            status["last_seq"], status["last_term"])
        if records is None or status["settings"] != mine["settings"]:
            # it has other changes than us, or is too far behind
            self.replica_seq = await self.call_replica(
                "install", self.shard.term, engine_to_data(self.shard.engine),
                timeout=self.copy_timeout)
        else:
            self.replica_seq = status["last_seq"]
            for i in range(0, len(records), BATCH_SIZE):
                await self.send(records[i:i + BATCH_SIZE], synced=False)
        # tell the replica that it's complete now
        await self.send([], synced=True)
        if self.replica_seq != self.shard.engine.last_seq:
            raise ReplicationError("the replica has different changes")
        self.in_sync = True

    async def keep_synced(self, wait=1.0):
        """Runs in the background so a replica that comes back catches up."""
        while True:
            if self.role == "primary" and self.replica and not self.in_sync:
                async with self.write_lock:
                    try:
                        await self.sync()
                    except (ShardError, StorageError, OSError):
                        pass  # try again next time
            await asyncio.sleep(wait)

    # called by the primary on the replica

    def check_term(self, term):
        if self.role == "primary" or term < self.shard.term:
            raise ReplicationError("there is a newer primary")
        if term > self.shard.term:
            self.shard.term = term
            self.save_state()

    async def replicate(self, term, records, synced):
        """Save changes from the primary and return the last number we have."""
        async with self.write_lock:
            self.check_term(term)
            # the same changes can arrive twice if an answer got lost
            last_seq = self.shard.engine.last_seq
            records = [r for r in records if r["seq"] > last_seq]
            if records:
                if records[0]["seq"] != last_seq + 1:
                    raise ReplicationError("some changes are missing")
                self.shard.write_records(records)
            if synced and not self.synced:
                self.synced = True
                self.save_state()
            return self.shard.engine.last_seq

    async def install(self, term, data):
        """Replace everything with a full copy of the primary."""
        async with self.write_lock:
            self.check_term(term)
            engine = engine_from_data(data)
            # if we crash halfway this copy must not become the primary
            self.synced = False
            self.save_state()
            self.shard.install(engine)
            return self.shard.engine.last_seq

    async def promote(self, replica):
        """Turn this replica into the primary, with a new replica."""
        async with self.write_lock:
            if self.role == "primary":
                raise ValueError("this is already the primary")
            if not self.synced:
                raise ReplicationError("this copy is incomplete")
            self.shard.term += 1
            self.save_state()
            self.role = "primary"
            self.replica = replica
            self.in_sync = False

    def close(self):
        self.shard.close()
