import os
import random
import subprocess
import sys
import time

import pytest

from shardx.core.document import Document
from shardx.distributed.shard import Shard
from shardx.storage.files import StorageError
from shardx.storage.wal import WriteAheadLog


def open_shard(path, **settings):
    return Shard(0, 1, path, lock_wait=0, **settings)


def contents(shard):
    engine = shard.engine
    return (engine.documents, engine.index.postings, engine.index.stats(),
            engine.last_seq)


def test_log_survives_reopening(tmp_path):
    log = WriteAheadLog(tmp_path / "log")
    records = [{"seq": 1, "text": "two\nlines"}, {"seq": 2, "text": "é ❤️"}]
    log.append(records[:1])
    log.append(records[1:])
    log.close()
    log = WriteAheadLog(tmp_path / "log")
    assert log.read() == records
    assert log.count == 2
    log.close()


def test_log_cut_off_at_every_byte(tmp_path):
    path = tmp_path / "log"
    log = WriteAheadLog(path)
    log.append([{"seq": i} for i in range(1, 4)])
    log.close()
    content = path.read_bytes()

    for size in range(len(content) + 1):
        path.write_bytes(content[:size])
        log = WriteAheadLog(path)
        complete = content[:size].count(b"\n")
        assert [r["seq"] for r in log.read()] == [1, 2, 3][:complete]
        # new records must not end up behind half a record
        log.append([{"seq": 99}])
        assert log.read()[-1] == {"seq": 99}
        assert log.count == complete + 1
        log.close()


def test_damage_in_the_middle_is_an_error(tmp_path):
    path = tmp_path / "log"
    log = WriteAheadLog(path)
    log.append([{"seq": i} for i in range(1, 4)])
    log.close()
    content = path.read_bytes()
    for i in range(len(content) - 1):
        damaged = bytearray(content)
        damaged[i] ^= 1
        path.write_bytes(damaged)
        with pytest.raises(StorageError):
            WriteAheadLog(path)


def test_random_changes_are_recovered(tmp_path):
    rng = random.Random(9)
    shard = open_shard(tmp_path, snapshot_every=70)
    for step in range(500):
        doc_id = str(rng.randrange(40))
        if rng.random() < 0.3:
            shard.delete_document(doc_id)
        else:
            text = " ".join(rng.choices(["a", "b", "c", "d"], k=5))
            shard.index_document(Document(doc_id, text, {"step": step}))
        if step % 50 == 0:
            before = contents(shard)
            shard.close()
            shard = open_shard(tmp_path, snapshot_every=70)
            assert contents(shard) == before
    assert shard.snapshot_seq > 0  # snapshots were made automatically
    assert shard.log.count < 70
    shard.close()


def test_crash_between_snapshot_and_clearing_log(tmp_path, monkeypatch):
    shard = open_shard(tmp_path)
    shard.index_document(Document("1", "one"))
    shard.index_document(Document("2", "two"))
    shard.delete_document("1")
    before = contents(shard)

    def crash():
        raise RuntimeError("crash")

    monkeypatch.setattr(shard.log, "clear", crash)
    with pytest.raises(RuntimeError):
        shard.save()
    shard.close()

    shard = open_shard(tmp_path)
    assert shard.log.count == 3
    assert contents(shard) == before
    shard.close()


def test_failed_log_write_changes_nothing(tmp_path, monkeypatch):
    shard = open_shard(tmp_path)
    shard.index_document(Document("1", "one"))
    before = contents(shard)

    real_fsync = os.fsync
    calls = []

    def fail_once(fd):
        calls.append(fd)
        if len(calls) == 1:
            raise OSError("disk error")
        real_fsync(fd)

    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", fail_once)
        with pytest.raises(OSError):
            shard.index_document(Document("2", "two"))
    assert contents(shard) == before

    shard.index_document(Document("3", "three"))
    after = contents(shard)
    shard.close()
    shard = open_shard(tmp_path)
    assert contents(shard) == after
    assert set(shard.engine.documents) == {"1", "3"}
    shard.close()


def test_missing_changes_are_an_error(tmp_path):
    shard = open_shard(tmp_path)
    for i in range(3):
        shard.index_document(Document(str(i), "text"))
    shard.close()
    path = tmp_path / "wal.log"
    lines = path.read_bytes().splitlines(keepends=True)
    path.write_bytes(lines[0] + lines[2])
    with pytest.raises(StorageError, match="missing"):
        open_shard(tmp_path)


def test_folder_can_only_be_used_once(tmp_path):
    shard = open_shard(tmp_path)
    with pytest.raises(StorageError, match="another process"):
        open_shard(tmp_path)
    shard.close()
    open_shard(tmp_path).close()


WRITE_LOOP = """
import sys
from shardx.core.document import Document
from shardx.distributed.shard import Shard

shard = Shard(0, 1, sys.argv[1], snapshot_every=25)
number = shard.engine.last_seq
while True:
    number += 1
    shard.index_document(Document(str(number), f"text {number}"))
    print(number, flush=True)
"""


def test_confirmed_writes_survive_a_kill(tmp_path):
    total = 0
    for attempt in range(5):
        process = subprocess.Popen(
            [sys.executable, "-c", WRITE_LOOP, str(tmp_path)],
            stdout=subprocess.PIPE, text=True)
        first = process.stdout.readline()
        time.sleep(0.1 + 0.017 * attempt)
        process.kill()
        rest = process.communicate()[0]
        # the last line can be cut off
        confirmed = (first + rest).split("\n")[:-1]

        shard = Shard(0, 1, tmp_path)
        ids = {int(doc_id) for doc_id in shard.engine.documents}
        shard.close()
        # nothing confirmed is lost and there are no holes. One extra is
        # possible if it was killed just before printing.
        assert ids == set(range(1, len(ids) + 1))
        assert int(confirmed[-1]) <= len(ids) <= int(confirmed[-1]) + 1
        total = len(ids)
    assert total > 25
