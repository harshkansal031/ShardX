import asyncio
import random

import pytest

from shardx.core.document import Document
from shardx.distributed.client import ReplicatedClient, ShardError
from shardx.distributed.replication import Node, ReplicationError
from shardx.distributed.shard import Shard


class Link:
    """Connects to another node, and can be broken in different ways."""

    url = ""

    def __init__(self, node=None):
        self.node = node
        self.mode = "ok"
        self.calls = []

    def __getattr__(self, name):
        async def call(*args):
            self.calls.append(name)
            if self.mode == "down" or self.node is None:
                raise ShardError("down")
            if self.mode == "slow":
                await asyncio.sleep(60)
            answer = await getattr(self.node, name)(*args)
            if self.mode == "answer lost" and name == "replicate":
                raise ShardError("answer lost")
            return answer
        return call


class Pair:
    """Two copies of one shard."""

    def __init__(self, path, snapshot_every=10000):
        self.path = path
        self.snapshot_every = snapshot_every
        self.nodes = [None, None]
        self.links = [Link(), Link()]
        self.primary = 0
        self.start(1)
        self.start(0)

    def start(self, copy):
        shard = Shard(0, 1, self.path / str(copy), lock_wait=0,
                      snapshot_every=self.snapshot_every)
        if copy == self.primary:
            node = Node(shard, "primary", self.links[1 - copy], timeout=0.05)
        else:
            node = Node(shard, "replica")
        self.nodes[copy] = node
        self.links[copy].node = node

    def crash(self, copy):
        self.nodes[copy].close()
        self.nodes[copy] = self.links[copy].node = None

    async def promote(self):
        old = self.primary
        self.primary = 1 - old
        await self.nodes[self.primary].promote(self.links[old])

    @property
    def main(self):
        return self.nodes[self.primary]

    @property
    def other(self):
        return self.nodes[1 - self.primary]

    def close(self):
        for node in self.nodes:
            if node:
                node.close()


@pytest.fixture
def pair(tmp_path):
    pair = Pair(tmp_path)
    yield pair
    pair.close()


def contents(node):
    engine = node.shard.engine
    return (engine.documents, engine.index.postings, engine.index.stats(),
            engine.last_seq, engine.last_term)


def doc(doc_id, text="text"):
    return Document(str(doc_id), text)


def run(test):
    asyncio.run(test())


def test_changes_are_copied(pair):
    async def test():
        await pair.main.index_documents([doc(1), doc(2)])
        await pair.main.index_documents([doc(1, "changed")])
        assert await pair.main.delete_document("2") is True
        assert await pair.main.delete_document("2") is False
        assert contents(pair.main) == contents(pair.other)
        status = await pair.main.status()
        assert status["replica_in_sync"] and status["replica_lag"] == 0
    run(test)


def test_replica_refuses_writes(pair):
    async def test():
        with pytest.raises(ReplicationError):
            await pair.other.index_documents([doc(1)])
        with pytest.raises(ReplicationError):
            await pair.other.delete_document("1")
    run(test)


@pytest.mark.parametrize("mode", ["down", "slow"])
def test_no_writes_without_replica(pair, mode):
    async def test():
        await pair.main.index_documents([doc(1)])
        link = pair.links[1]
        link.mode = mode
        with pytest.raises(ReplicationError):
            await pair.main.index_documents([doc(2)])
        # from now on it's refused before anything changes
        before = contents(pair.main)
        with pytest.raises(ReplicationError):
            await pair.main.index_documents([doc(3)])
        assert contents(pair.main) == before
        assert (await pair.main.status())["replica_lag"] == 1
        assert (await pair.main.search("text"))  # reading still works

        link.mode = "ok"
        await pair.main.index_documents([doc(3)])
        assert contents(pair.main) == contents(pair.other)
        assert "install" not in link.calls  # only missing changes were sent
    run(test)


def test_lost_answer_does_not_apply_twice(pair):
    async def test():
        await pair.main.index_documents([doc(1)])
        pair.links[1].mode = "answer lost"
        with pytest.raises(ReplicationError):
            await pair.main.index_documents([doc(2)])
        pair.links[1].mode = "ok"
        await pair.main.index_documents([doc(2)])
        assert contents(pair.main) == contents(pair.other)
        # the same message again
        records = pair.main.shard.log.read()
        await pair.other.replicate(pair.main.shard.term, records, True)
        assert contents(pair.main) == contents(pair.other)
    run(test)


def test_replica_far_behind_gets_full_copy(pair):
    async def test():
        await pair.main.index_documents([doc(1)])
        pair.links[1].mode = "down"
        with pytest.raises(ReplicationError):
            await pair.main.index_documents([doc(2)])
        await pair.main.save()  # clears the log
        pair.links[1].mode = "ok"
        await pair.main.index_documents([doc(3)])
        assert "install" in pair.links[1].calls
        assert contents(pair.main) == contents(pair.other)

        # it should also be on the disk of the replica
        before = contents(pair.other)
        pair.crash(1)
        pair.start(1)
        assert contents(pair.other) == before
    run(test)


def test_replica_catches_up_in_background(pair):
    async def test():
        pair.crash(1)
        with pytest.raises(ReplicationError):
            await pair.main.index_documents([doc(1)])
        task = asyncio.create_task(pair.main.keep_synced(wait=0.01))
        pair.start(1)
        for _ in range(200):
            if pair.main.in_sync:
                break
            await asyncio.sleep(0.01)
        task.cancel()
        assert contents(pair.main) == contents(pair.other)
        assert pair.other.synced
    run(test)


def test_failover_and_old_primary_returns(pair):
    async def test():
        await pair.main.index_documents([doc(1)])
        # this change only reaches the old primary
        pair.links[1].mode = "down"
        with pytest.raises(ReplicationError):
            await pair.main.index_documents([doc("unconfirmed")])
        pair.links[1].mode = "ok"

        pair.crash(0)
        await pair.promote()
        assert (await pair.main.get_document("1")) == doc(1)
        with pytest.raises(ReplicationError):
            await pair.main.index_documents([doc(2)])

        # has the same number of changes as the new one, but another one
        pair.start(0)
        await pair.main.index_documents([doc(2)])
        assert contents(pair.main) == contents(pair.other)
        assert await pair.other.get_document("unconfirmed") is None
    run(test)


def test_old_primary_that_is_still_running_is_blocked(pair):
    async def test():
        await pair.main.index_documents([doc(1)])
        old = pair.main
        await pair.promote()
        with pytest.raises(ReplicationError):
            await old.index_documents([doc(2)])
        with pytest.raises(ReplicationError, match="newer primary"):
            await old.index_documents([doc(3)])
        assert await pair.main.get_document("2") is None
    run(test)


def test_records_after(pair):
    async def test():
        for i in range(1, 6):
            await pair.main.index_documents([doc(i)])
        shard = pair.main.shard
        assert [r["seq"] for r in shard.records_after(2, 1)] == [3, 4, 5]
        assert [r["seq"] for r in shard.records_after(0, 0)] == [1, 2, 3, 4, 5]
        assert shard.records_after(5, 1) == []
        # same number but made by another primary, so it's another change
        assert shard.records_after(2, 7) is None
        assert shard.records_after(5, 7) is None
        assert shard.records_after(6, 1) is None
        shard.save()
        assert shard.records_after(2, 1) is None
        await pair.main.index_documents([doc(6)])
        assert [r["seq"] for r in shard.records_after(5, 1)] == [6]
        assert shard.records_after(5, 7) is None
    run(test)


def test_incomplete_replica(pair, monkeypatch):
    async def test():
        # a new replica that never heard from the primary
        with pytest.raises(ReplicationError):
            await pair.other.promote(Link())
        with pytest.raises(ShardError):
            await pair.other.search("text")

        await pair.main.index_documents([doc(1)])
        assert await pair.other.search("text")

        # crash in the middle of a full copy
        data = {"documents.json": [], "settings.json": {}, "index.json": {
            "postings": {}, "doc_lengths": {}, "last_seq": 0, "last_term": 0}}

        def crash(engine):
            raise RuntimeError("crash")

        monkeypatch.setattr(pair.other.shard, "install", crash)
        with pytest.raises(RuntimeError):
            await pair.other.install(pair.main.shard.term, data)
        pair.crash(1)
        pair.start(1)
        with pytest.raises(ReplicationError):
            await pair.other.promote(Link())
    run(test)


@pytest.mark.parametrize("seed", range(20))
def test_random_failures(tmp_path, seed):
    """Confirmed changes must never get lost, whatever happens."""
    rng = random.Random(seed)
    pair = Pair(tmp_path, snapshot_every=rng.choice([5, 20, 1000]))
    # The values each document can have. There can be more than one after an
    # error, because then we don't know if the change happened.
    possible = {str(i): {None} for i in range(6)}

    async def check():
        for doc_id, values in possible.items():
            found = await pair.main.get_document(doc_id)
            assert (found.text if found else None) in values

    async def test():
        confirmed = 0
        for step in range(150):
            action = rng.random()
            if action < 0.7:
                doc_id = rng.choice(list(possible))
                value = f"value{step}" if rng.random() < 0.8 else None
                try:
                    if value:
                        await pair.main.index_documents([doc(doc_id, value)])
                    else:
                        await pair.main.delete_document(doc_id)
                    possible[doc_id] = {value}
                    confirmed += 1
                except ShardError:
                    possible[doc_id].add(value)
            elif action < 0.8:
                modes = ["ok", "ok", "down", "answer lost"]
                pair.links[1 - pair.primary].mode = rng.choice(modes)
            elif action < 0.9:
                copy = rng.choice([0, 1])
                pair.crash(copy)
                pair.start(copy)
            elif pair.other.synced:
                old = pair.primary
                pair.crash(old)
                await pair.promote()
                await check()
                pair.start(old)
            await check()

        pair.links[0].mode = pair.links[1].mode = "ok"
        await pair.main.index_documents([doc("last")])
        assert contents(pair.main) == contents(pair.other)
        assert confirmed > 20

    try:
        asyncio.run(test())
    finally:
        pair.close()


def test_reading_uses_replica(pair):
    async def test():
        client = ReplicatedClient(pair.links[0], pair.links[1], timeout=0.05)
        await client.index_documents([doc(1)])
        for mode in ("down", "slow"):
            pair.links[0].mode = mode
            client.primary_failed_at = None
            assert await client.get_document("1") == doc(1)
        # the primary is not tried again right away
        pair.links[0].calls.clear()
        await client.get_document("1")
        assert pair.links[0].calls == []

        pair.links[1].mode = "down"
        with pytest.raises(ShardError):
            await client.get_document("1")
    run(test)
