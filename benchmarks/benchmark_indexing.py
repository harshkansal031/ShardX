"""Measures indexing speed, memory, disk use and recovery time."""

import gc
import multiprocessing
import statistics
import tempfile
from pathlib import Path

import psutil
from common import make_documents, save_results, timed

from shardx.core.engine import SearchEngine
from shardx.distributed.shard import Shard
from shardx.storage.index_store import IndexStore

SIZES = [1000, 5000, 20000]
RUNS = 3


def measure(size):
    """Runs in a new process, so earlier tests don't affect the memory."""
    docs = make_documents(size)
    text_size = sum(len(doc.text) for doc in docs)

    def add_all():
        engine = SearchEngine()
        for doc in docs:
            engine.add(doc)
        return engine

    process = psutil.Process()
    gc.collect()
    before = process.memory_info().rss
    engine = add_all()  # also the warm up
    memory = process.memory_info().rss - before
    memory_time = statistics.median(timed(add_all) for _ in range(RUNS))

    with tempfile.TemporaryDirectory() as folder:
        folder = Path(folder)
        store = IndexStore(folder / "store")
        save_time = statistics.median(
            timed(lambda: store.save(engine)) for _ in range(RUNS))
        disk = sum(f.stat().st_size for f in store.path.rglob("*.json"))

        # with the write-ahead log, 500 documents at a time
        times = []
        for run in range(RUNS):
            path = folder / f"shard-{run}"
            shard = Shard(0, 1, path, snapshot_every=10 ** 9)

            def add_to_shard():
                for i in range(0, size, 500):
                    shard.index_documents(docs[i:i + 500])

            times.append(timed(add_to_shard))
            if run < RUNS - 1:
                shard.close()

        def restart():
            nonlocal shard
            shard.close()
            shard = Shard(0, 1, path, snapshot_every=10 ** 9)

        from_log = statistics.median(timed(restart) for _ in range(RUNS))
        shard.save()
        from_snapshot = statistics.median(timed(restart) for _ in range(RUNS))
        assert shard.get_stats()["doc_count"] == size
        shard.close()

    return {
        "documents": size,
        "text_mb": round(text_size / 1e6, 2),
        "in_memory_docs_per_second": round(size / memory_time),
        "with_log_docs_per_second": round(size / statistics.median(times)),
        "memory_mb": round(memory / 1e6, 1),
        "disk_mb": round(disk / 1e6, 1),
        "save_seconds": round(save_time, 3),
        "recover_from_log_seconds": round(from_log, 3),
        "recover_from_snapshot_seconds": round(from_snapshot, 3),
    }


def main():
    with multiprocessing.get_context("spawn").Pool(1, maxtasksperchild=1) as pool:
        results = pool.map(measure, SIZES, chunksize=1)
    save_results("indexing", {"runs": RUNS, "sizes": results})


if __name__ == "__main__":
    main()
