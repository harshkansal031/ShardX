import json

import pytest

from shardx.core.document import Document
from shardx.storage.files import StorageError
from shardx.storage.index_store import IndexStore


@pytest.fixture
def store(tmp_path):
    store = IndexStore(tmp_path / "index")
    engine = store.create(stop_words=["the"], k1=1.5, b=0.5)
    engine.add(Document("1", "the search engine", {"lang": "en"}))
    engine.add(Document("2", "हिन्दी search ❤️"))
    engine.add(Document("3", ""))
    store.save(engine)
    return store


def test_loaded_index_is_the_same(store):
    engine = store.load()
    assert engine.bm25.k1 == 1.5
    assert engine.bm25.b == 0.5
    assert engine.index.analyzer.stop_words == {"the"}
    assert engine.get("1") == Document("1", "the search engine", {"lang": "en"})
    assert engine.index.get_postings("search") == {"1": [1], "2": [1]}
    assert engine.index.stats()["doc_count"] == 3
    assert engine.index.stats()["total_tokens"] == 4


def test_changes_after_loading(store):
    engine = store.load()
    engine.update(Document("1", "new text"))
    engine.delete("2")
    store.save(engine)

    engine = store.load()
    assert engine.search("search") == []
    assert [r.doc_id for r in engine.search("new")] == ["1"]
    assert set(engine.documents) == {"1", "3"}
    assert len(store.snapshots()) == 1


def test_unsaved_changes_are_not_kept(store):
    store.load().delete("1")
    assert store.load().get("1") is not None


def test_create_twice(store):
    with pytest.raises(StorageError):
        store.create()
    assert store.load().get("1") is not None


def test_load_missing_index(tmp_path):
    with pytest.raises(StorageError):
        IndexStore(tmp_path).load()


def test_delete(store):
    store.delete()
    assert not store.path.exists()
    with pytest.raises(StorageError):
        store.delete()


def test_delete_keeps_other_files(store):
    notes = store.path / "notes.txt"
    notes.write_text("keep me")
    store.delete()
    assert notes.read_text() == "keep me"
    assert not store.exists()


def test_unsupported_version(store):
    meta = json.loads(store.meta_path.read_text())
    meta["format_version"] = 99
    store.meta_path.write_text(json.dumps(meta))
    with pytest.raises(StorageError, match="version"):
        store.load()
