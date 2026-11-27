# ShardX

A distributed full-text search engine written from scratch in Python. I'm
building it to learn how search engines like Elasticsearch work internally.

The main parts (inverted index, query parser, BM25, storage, sharding) are
written by hand instead of using a search library.

## Status

Working so far:

- Boolean, phrase and prefix queries, ranked with BM25
- Saving and loading the index
- Splitting documents over several shard processes and searching all of them

Not done yet: replicas, a write-ahead log, caching, the public API and
benchmarks. Changes that were not saved are lost if a shard crashes.

The full plan is in the [roadmap](ShardX_From_Scratch_Build_Roadmap.md), and
notes on why things are done a certain way are in
[design decisions](docs/design-decisions.md). There is also an
[architecture overview](docs/architecture.md).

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

## Example

Search in one process:

```python
from shardx.core.document import Document
from shardx.core.engine import SearchEngine

engine = SearchEngine()
engine.add(Document("1", "a distributed search engine"))
engine.add(Document("2", "a car engine"))

for result in engine.search("engine NOT car"):
    print(result.doc_id, result.score)
```

Start 3 shard processes and search them:

```
python examples/local_cluster.py
```

## Running tests

```
python -m pytest
```
