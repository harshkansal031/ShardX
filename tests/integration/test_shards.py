import pytest

from shardx.core.document import Document
from shardx.distributed.router import ShardRouter
from shardx.distributed.shard import Shard
from shardx.storage.files import StorageError


def open_shards(path):
    return [Shard(i, 3, path / f"shard-{i}") for i in range(3)]


@pytest.fixture
def shards(tmp_path):
    shards = open_shards(tmp_path)
    router = ShardRouter(3)
    for i in range(60):
        doc = Document(f"doc-{i}", f"number{i} shared text")
        shards[router.route(doc.doc_id)].index_document(doc)
    return shards


def test_each_document_is_on_one_shard(shards):
    for i in range(60):
        owners = [s for s in shards if s.get_document(f"doc-{i}")]
        assert len(owners) == 1
    assert sum(s.get_stats()["doc_count"] for s in shards) == 60


def test_wrong_shard_is_rejected(shards):
    owner = ShardRouter(3).route("new")
    wrong = shards[(owner + 1) % 3]
    with pytest.raises(ValueError):
        wrong.index_document(Document("new", "text"))
    assert wrong.get_document("new") is None


def test_same_id_replaces_document(shards):
    shard = shards[ShardRouter(3).route("doc-0")]
    count = shard.get_stats()["doc_count"]
    shard.index_document(Document("doc-0", "changed"))
    assert shard.get_stats()["doc_count"] == count
    assert shard.search("number0") == []
    assert [r.doc_id for r in shard.search("changed")] == ["doc-0"]


def test_local_search(shards):
    for shard in shards:
        found = {r.doc_id for r in shard.search("shared", k=100)}
        assert found == set(shard.engine.documents)


def test_shards_save_independently(shards, tmp_path):
    counts = [s.get_stats()["doc_count"] for s in shards]
    shards[0].save()
    shards[2].save()
    reopened = [s.get_stats()["doc_count"] for s in open_shards(tmp_path)]
    assert reopened == [counts[0], 0, counts[2]]


def test_load_goes_back_to_saved_version(shards):
    shard = shards[0]
    shard.save()
    before = shard.get_stats()
    for doc_id in list(shard.engine.documents):
        assert shard.delete_document(doc_id)
    shard.load()
    assert shard.get_stats() == before


def test_wrong_id_or_count_is_rejected(shards, tmp_path):
    with pytest.raises(StorageError):
        Shard(0, 4, tmp_path / "shard-0")
    with pytest.raises(StorageError):
        Shard(1, 3, tmp_path / "shard-0")
    with pytest.raises(ValueError):
        Shard(3, 3, tmp_path / "shard-3")


def test_changed_settings_are_rejected(tmp_path):
    Shard(0, 1, tmp_path, stop_words=["The"])
    Shard(0, 1, tmp_path, stop_words=["the"])
    Shard(0, 1, tmp_path)
    with pytest.raises(StorageError):
        Shard(0, 1, tmp_path, stop_words=["a"])


def test_health(shards):
    assert shards[1].health() == {
        "shard_id": 1, "shard_count": 3, "status": "up"}
