"""Measures query latency in one process, without shards or HTTP."""

import random

from common import make_documents, save_results, summarize, timed

from shardx.core.engine import SearchEngine

SIZES = [1000, 5000, 20000]
QUERIES = 100
RUNS = 3


def make_query_types():
    rng = random.Random(4)

    def common():
        return f"w{rng.randrange(20)}"

    def rare():
        return f"w{rng.randrange(2000, 20000)}"

    types = {
        "rare word": lambda: rare(),
        "common word": lambda: common(),
        "common OR common": lambda: f"{common()} {common()}",
        "common AND rare": lambda: f"{common()} AND {rare()}",
        "common NOT common": lambda: f"{common()} NOT {common()}",
        "phrase of common words": lambda: f'"{common()} {common()}"',
        "prefix": lambda: f"w{rng.randint(100, 999)}*",
    }
    return {name: [make() for _ in range(QUERIES)]
            for name, make in types.items()}


def main():
    query_types = make_query_types()
    results = {}
    for size in SIZES:
        engine = SearchEngine()
        for doc in make_documents(size):
            engine.add(doc)
        results[f"{size} documents"] = {}
        for name, queries in query_types.items():
            for query in queries[:10]:  # warm up
                engine.search(query)
            times = [timed(lambda: engine.search(query))
                     for _ in range(RUNS) for query in queries]
            results[f"{size} documents"][name] = summarize(times)
    save_results("queries", {
        "queries_per_type": QUERIES, "runs": RUNS, "sizes": results})


if __name__ == "__main__":
    main()
