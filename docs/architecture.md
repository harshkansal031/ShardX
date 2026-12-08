# Architecture

## One shard

```
document -> Analyzer -> InvertedIndex
query    -> QueryParser -> executor -> BM25 -> top k
```

| File | What it does |
|---|---|
| `core/document.py` | Holds and checks a document |
| `core/analyzer.py` | Turns text into terms with positions |
| `core/inverted_index.py` | Maps terms to documents and positions |
| `core/query_parser.py` | Turns a query into a tree |
| `core/query_executor.py` | Finds the documents that match the tree |
| `core/scorer.py` | BM25 and top k |
| `core/engine.py` | Combines the parts above |
| `storage/index_store.py` | Saves and loads an engine |
| `storage/wal.py` | Logs changes so they survive a crash |

## Many shards

Every primary and replica is a process with its own folder.

```
                      +-> shard 0 primary -> shard 0 replica
client -> Coordinator +-> shard 1 primary -> shard 1 replica
                      +-> shard 2 primary -> shard 2 replica
```

| File | What it does |
|---|---|
| `distributed/router.py` | Decides which shard owns a document |
| `distributed/shard.py` | An engine with its own storage |
| `distributed/replication.py` | Makes a shard a primary or replica and copies changes |
| `distributed/shard_server.py` | Runs a shard as an HTTP process |
| `distributed/client.py` | Calls a shard, in this process or over HTTP |
| `distributed/coordinator.py` | Sends requests to shards and combines answers |
| `distributed/merger.py` | Merges the best results of all shards |
| `distributed/registry.py` | Remembers the address and status of shards |
| `distributed/local_cluster.py` | Starts shards for the example and tests |

**Adding a document:** the coordinator hashes the id and sends the document to the
primary of the shard that owns it. The primary writes it to its log, sends it to
the replica and answers when the replica has it on disk too.

**Searching:** the coordinator collects numbers for scoring from all shards, then
searches all shards and merges the results. If a primary doesn't answer, its replica is used.

The reasons for these choices are in [design-decisions.md](design-decisions.md).

## API

```
browser or program -> API -> one Coordinator per index -> shard processes
```

| File | What it does |
|---|---|
| `api/routes.py` | The HTTP endpoints |
| `api/schemas.py` | What requests have to look like |
| `api/manager.py` | Creates and opens indexes |
| `api/index.html` | The search page |
| `utils/cache.py` | Remembers recent results |
| `utils/metrics.py` | Counts requests and measures latency |
