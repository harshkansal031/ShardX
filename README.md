# ShardX

A distributed full-text search engine written from scratch in Python. I'm
building it to learn how search engines like Elasticsearch work internally.

The main parts (inverted index, query parser, BM25, storage, sharding) are
written by hand instead of using a search library.

## Status

The document model, text analyzer and in-memory inverted index are done. Next up
is the query parser and search.

The full plan is in the [roadmap](ShardX_From_Scratch_Build_Roadmap.md), and
notes on why things are done a certain way are in
[design decisions](docs/design-decisions.md).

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

## Running tests

```
python -m pytest
```
