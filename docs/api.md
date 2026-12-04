# API

Start it with `python -m shardx.api`. Options are `--port` (default 8000) and
`--data` (default `data`). There is a small search page at
<http://127.0.0.1:8000> and generated documentation at `/docs`.

There is no login, so it only accepts connections from this computer.

| Method | Path | What it does |
|---|---|---|
| GET | `/health` | Status of every shard |
| GET | `/metrics` | Request counts, latencies and cache hit rates |
| GET | `/indexes` | List the indexes |
| POST | `/indexes` | Create an index |
| GET | `/indexes/{name}/stats` | Number of documents and words |
| PUT | `/indexes/{name}/documents/{id}` | Add or replace a document |
| POST | `/indexes/{name}/documents` | Add or replace up to 10,000 documents |
| GET | `/indexes/{name}/documents/{id}` | Get a document |
| DELETE | `/indexes/{name}/documents/{id}` | Delete a document |
| POST | `/indexes/{name}/search` | Search |
| POST | `/indexes/{name}/commit` | Save a snapshot now |
| GET | `/indexes/{name}/shards` | What every process is doing |
| POST | `/indexes/{name}/repair` | Start processes that have stopped |
| POST | `/indexes/{name}/shards/{id}/promote` | Make the replica the primary |

Changes are safe as soon as the request succeeds, `commit` is not needed for that.
It only makes the next start faster.

## Examples

Create an index. `shards` can be 1 to 16 and can't be changed later. Every shard is
one process, or two with replicas.

```
POST /indexes
{"name": "books", "shards": 3, "replicas": true}
```

Add documents:

```
PUT /indexes/books/documents/1
{"text": "a distributed search engine", "metadata": {"year": 2026}}

POST /indexes/books/documents
{"documents": [{"id": "2", "text": "a car engine"}, {"id": "3", "text": "a cat"}]}
```

Search. `k` is the number of results, from 1 to 1000. With
`"allow_partial": false` the search fails if any shard doesn't answer.

```
POST /indexes/books/search
{"query": "engine NOT car", "k": 10}

{
  "results": [{"doc_id": "1", "score": 0.4, "text": "...", "metadata": {"year": 2026}}],
  "partial": false,
  "failed_shards": {},
  "cached": false,
  "took_ms": 8.1
}
```

## Query syntax

| Query | Finds documents with |
|---|---|
| `search engine` | either word |
| `search AND engine` | both words |
| `engine NOT car` | engine but not car |
| `"search engine"` | exactly this phrase |
| `eng*` | words that start with eng |
| `(a OR b) AND c` | brackets for grouping |

## Errors

Errors look like `{"error": "..."}`.

| Status | Meaning |
|---|---|
| 400 | Something in the request is wrong, for example the query |
| 404 | The index or document doesn't exist |
| 422 | A field is missing, has the wrong type or is out of range |
| 503 | A shard or replica didn't answer. A change may still have happened, trying again is safe |

A 422 is made by FastAPI and has a `detail` field instead of `error`.

## When a process stops

1. `GET /indexes/{name}/shards` shows which one isn't running.
2. `POST /indexes/{name}/repair` starts it again. No confirmed changes are lost.
3. If a primary can't start anymore, for example because its files are damaged,
   use `promote`. If the damaged copy still doesn't start after that, delete its
   folder and use `repair`. It gets a full copy from the new primary.
