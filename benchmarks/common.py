import json
import os
import platform
import random
import time
from importlib.metadata import version
from pathlib import Path

from shardx.core.document import Document
from shardx.utils.metrics import percentile

RESULTS = Path(__file__).parent / "results"


def make_documents(count, words=80, vocabulary=20000, seed=1):
    """Make random documents where a few words are very common.

    Word number n is used about 1/n as often as the first one, which is
    roughly how real languages work.
    """
    rng = random.Random(seed)
    vocab = [f"w{i}" for i in range(vocabulary)]
    weights = [1 / (i + 1) for i in range(vocabulary)]
    return [Document(f"doc-{i}", " ".join(rng.choices(
                vocab, weights, k=rng.randint(words // 2, words * 3 // 2))))
            for i in range(count)]


def make_queries(count, seed=2):
    """Make a mix of the different query types."""
    rng = random.Random(seed)

    def word():
        # both common and rare words
        return f"w{int(10 ** rng.uniform(0, 4))}"

    kinds = [
        lambda: word(),
        lambda: f"{word()} {word()}",
        lambda: f"{word()} AND {word()}",
        lambda: f"{word()} NOT {word()}",
        lambda: f'"w{rng.randrange(20)} w{rng.randrange(20)}"',
        lambda: f"w{rng.randint(100, 999)}*",
    ]
    return [kinds[i % len(kinds)]() for i in range(count)]


def timed(function):
    start = time.perf_counter()
    function()
    return time.perf_counter() - start


def summarize(times):
    """Turn a list of seconds into milliseconds with percentiles."""
    return {f"p{p}_ms": round(percentile(times, p) * 1000, 3)
            for p in (50, 95, 99)}


def save_results(name, results):
    data = {
        "date": time.strftime("%Y-%m-%d %H:%M"),
        "machine": {
            "os": platform.platform(),
            "cpu": platform.processor(),
            "cores": os.cpu_count(),
            "python": platform.python_version(),
        },
        "packages": {name: version(name)
                     for name in ("fastapi", "uvicorn", "httpx", "sniffio")},
        "results": results,
    }
    RESULTS.mkdir(exist_ok=True)
    path = RESULTS / f"{name}.json"
    path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8",
                    newline="\n")
    print(json.dumps(results, indent=2))
    print(f"saved to {path}")
