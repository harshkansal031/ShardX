import os
import subprocess
import sys
import time

import pytest

from shardx.core.document import Document
from shardx.storage.files import StorageError
from shardx.storage.index_store import IndexStore


@pytest.fixture
def store(tmp_path):
    store = IndexStore(tmp_path / "index")
    engine = store.create()
    engine.add(Document("1", "old text"))
    store.save(engine)
    return store


@pytest.mark.parametrize(
    "name", ["settings.json", "documents.json", "index.json"])
def test_damaged_file(store, name):
    path = store.snapshots()[0] / name
    content = path.read_bytes()

    path.write_bytes(content[:-1])
    with pytest.raises(StorageError):
        store.load()

    path.write_bytes(content.replace(b":", b";").replace(b"o", b"0"))
    with pytest.raises(StorageError):
        store.load()

    path.unlink()
    with pytest.raises(StorageError):
        store.load()


@pytest.mark.parametrize("content", [b"", b"{", b"[]", b"{}", b"\xff\xfe"])
def test_damaged_meta(store, content):
    store.meta_path.write_bytes(content)
    with pytest.raises(StorageError):
        store.load()


def test_failed_save_keeps_old_index(store, monkeypatch):
    engine = store.load()
    engine.update(Document("1", "new text"))

    def fail(*args):
        raise OSError("disk error")

    with monkeypatch.context() as patch:
        patch.setattr(os, "replace", fail)
        with pytest.raises(OSError):
            store.save(engine)
    assert store.load().get("1").text == "old text"

    # saving again works and cleans up the unused snapshot
    store.save(engine)
    assert store.load().get("1").text == "new text"
    assert len(store.snapshots()) == 1


# saves forever, all documents always have the same number as text
SAVE_LOOP = """
import sys
from shardx.core.document import Document
from shardx.storage.index_store import IndexStore

store = IndexStore(sys.argv[1])
engine = store.load()
number = 0
while True:
    number += 1
    for i in range(200):
        engine.update(Document(str(i), f"version {number}"))
    store.save(engine)
    print(number, flush=True)
"""


def test_process_killed_while_saving(tmp_path):
    store = IndexStore(tmp_path / "index")
    store.create()

    for attempt in range(5):
        process = subprocess.Popen(
            [sys.executable, "-c", SAVE_LOOP, str(store.path)],
            stdout=subprocess.PIPE, text=True)
        process.stdout.readline()  # wait for the first save
        time.sleep(0.013 * attempt)
        process.kill()
        saved = process.communicate()[0].split()

        engine = store.load()
        texts = {doc.text for doc in engine.documents.values()}
        assert len(engine.documents) == 200
        assert len(texts) == 1  # never a mix of two versions
        # a save that was reported as finished can't be lost
        last_saved = int(saved[-1]) if saved else 1
        assert int(texts.pop().split()[1]) >= last_saved
