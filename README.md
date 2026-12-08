# ShardX

A distributed full-text search engine written from scratch in Python. I'm
building it to learn how search engines like Elasticsearch work internally.

The main parts (inverted index, query parser, BM25, storage, sharding,
replication) are written by hand instead of using a search library.

## What it can do

- Boolean, phrase and prefix queries, ranked with BM25
- Split documents over several shard processes and search them in parallel, with
  exactly the same results as a single index
- Survive crashes with a write-ahead log and snapshots
- Keep a replica of every shard, with manual failover
- Query cache, REST API and a small search page

It runs on one computer and is a learning project, not something for production.
Failover has to be started by hand, there is no login, and fuzzy search and
stemming are not included.

## Setup

Needs Python 3.10 or newer.

```
python -m venv .venv
```

Activate the virtual environment:

- PowerShell: `.venv\Scripts\Activate.ps1`
- Git Bash: `source .venv/Scripts/activate`
- Mac/Linux: `source .venv/bin/activate`

Then install the project:

```
python -m pip install -e ".[dev]"
```

## Usage

Start the API and open <http://127.0.0.1:8000>:

```
python -m shardx.api
```

Or use it from Python, in one process:

```python
from shardx.core.document import Document
from shardx.core.engine import SearchEngine

engine = SearchEngine()
engine.add(Document("1", "a distributed search engine"))
engine.add(Document("2", "a car engine"))

for result in engine.search("engine NOT car"):
    print(result.doc_id, result.score)
```

This example starts 3 shards with replicas, searches them and stops some of them:

```
python examples/local_cluster.py
```

## Results

With 20,000 documents on one laptop, 3 shards had half the P95 latency of 1 shard
(12.5 ms and 25.4 ms). 6 shards were not faster than 3, because the coordinator
becomes the bottleneck. The details are in [benchmarks](docs/benchmarks.md).

## Running tests

```
python -m pytest -n 4
```

Some tests start real processes and kill them, `-n 4` runs 4 tests at a time.

## Documentation

- [Architecture](docs/architecture.md)
- [Design decisions](docs/design-decisions.md)
- [API](docs/api.md)
- [Benchmarks](docs/benchmarks.md)
- [Original roadmap](ShardX_From_Scratch_Build_Roadmap.md)
