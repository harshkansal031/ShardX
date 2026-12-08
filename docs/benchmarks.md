# Benchmarks

## Setup

- Intel Core i5-13450HX (16 threads), 32 GB RAM, Windows 11, Python 3.10
- Random documents of about 80 words, from a vocabulary of 20,000 words. Word
  number n is used about 1/n as often as the first word, similar to real text.
- 120 mixed queries: single words, OR, AND, NOT, phrases and prefixes
- Everything is warmed up first and measured 3 times (5 for the optimizations).
  Percentiles are over all runs together, other numbers are medians.
- All processes run on the same laptop, which was also running other programs.

The raw results, with exact versions, are in `benchmarks/results/`. To run them
again, use one at a time and close other programs:

```
python benchmarks/benchmark_indexing.py
python benchmarks/benchmark_queries.py
python benchmarks/benchmark_distributed.py
python benchmarks/benchmark_optimizations.py
```

## Correctness

Before measuring, the distributed benchmark checks that all 120 queries give
exactly the same documents, order and scores as a single engine, for 1, 3 and 6
shards.

## Indexing (one shard)

| Documents | In memory (docs/s) | With log (docs/s) | Memory | On disk | Recover from log | Recover from snapshot |
|---|---|---|---|---|---|---|
| 1,000 | 7,680 | 7,119 | 14 MB | 1.7 MB | 0.17 s | 0.06 s |
| 5,000 | 6,028 | 5,576 | 69 MB | 8.2 MB | 0.91 s | 0.46 s |
| 20,000 | 7,068 | 6,468 | 274 MB | 32.8 MB | 3.20 s | 1.39 s |

- With batches of 500, the write-ahead log costs less than 10%.
- Speed doesn't go down with more documents.
- Memory is about 37 times the size of the text. Python dictionaries and lists are
  convenient but large.
- A snapshot loads more than twice as fast as repeating the log.

## Queries (one process, 20,000 documents)

| Query | P50 | P95 | P99 |
|---|---|---|---|
| Rare word | 0.04 ms | 0.08 ms | 0.11 ms |
| Common AND rare | 0.31 ms | 0.92 ms | 1.19 ms |
| Prefix | 0.40 ms | 2.22 ms | 2.87 ms |
| Common NOT common | 5.54 ms | 13.34 ms | 15.24 ms |
| Phrase of common words | 8.66 ms | 19.84 ms | 39.19 ms |
| Common word | 10.65 ms | 20.80 ms | 22.32 ms |
| Common OR common | 20.61 ms | 30.93 ms | 34.83 ms |

The time depends on how many documents match, because every match gets a score.

## Shards (20,000 documents, shards are processes using HTTP)

| | Clients | Queries/s | P50 | P95 | P99 |
|---|---|---|---|---|---|
| 1 shard | 1 | 109 | 4.6 ms | 25.4 ms | 30.2 ms |
| 3 shards | 1 | 144 | 5.5 ms | 12.5 ms | 13.9 ms |
| 3 shards, called one by one | 1 | 67 | 10.8 ms | 30.0 ms | 34.3 ms |
| 6 shards | 1 | 106 | 8.8 ms | 12.3 ms | 13.1 ms |
| 1 shard | 4 | 130 | 28.5 ms | 63.5 ms | 69.5 ms |
| 3 shards | 4 | 177 | 21.2 ms | 32.6 ms | 37.8 ms |
| 6 shards | 4 | 105 | 37.2 ms | 46.6 ms | 177.1 ms |
| 1 shard | 16 | 131 | 110.3 ms | 201.0 ms | 234.1 ms |
| 3 shards | 16 | 122 | 122.6 ms | 195.7 ms | 239.8 ms |
| 6 shards | 16 | 72 | 210.8 ms | 308.2 ms | 383.1 ms |

- **3 shards halve the P95 of 1 shard.** Slow queries are split over 3 processes.
- **The P50 gets a little worse.** Most queries are fast, and calling 3 shards
  twice costs more than the search itself. Without shards or HTTP the P50 is only
  1.4 ms (P95 21.7 ms).
- **Calling the shards in parallel is about 2 times faster** than one by one.
- **6 shards are slower than 3.** Every search makes 2 calls per shard, and the
  coordinator is one Python process that can use one CPU core. In a profile, that
  core was busy almost all the time. More shards mean more work for it.
- For the same reason, more clients don't give much more throughput.

### A slow import

The first results were much worse: 3 shards had 72 queries/s and were slower than
1 shard. A profile showed that the coordinator spent more than half of its time
looking for a Python module. The HTTP library tries `import sniffio` on every
request, and Python doesn't remember that a module is missing. Adding the package
doubled the speed:

| 3 shards, 1 client | Queries/s | P50 | P95 |
|---|---|---|---|
| Without sniffio | 72 | 12.6 ms | 19.5 ms |
| With sniffio | 144 | 5.5 ms | 12.5 ms |

The old results are in `distributed_without_sniffio.json`.

## Failures (3 shards with replicas)

| | Queries/s | P95 | Errors | Partial results |
|---|---|---|---|---|
| All running | 140 | 12.8 ms | 0% | 0% |
| One primary stopped | 140 | 12.3 ms | 0% | 0% |
| Primary and replica stopped | 0.6 | 1,846 ms | 0% | 100% |

- Losing a primary has no visible effect on searching, because the replica answers.
- If both copies of a shard are gone, every search waits until connecting to them
  fails. This would be better if a failed shard was skipped for a while. This row
  uses only 5 queries.
- Starting both processes again took 2.1 seconds until results were complete.

## Optimizations

| | Before | After | |
|---|---|---|---|
| 100 prefix searches | 176 ms | 11 ms | 15.5 times faster |
| 1 prefix search after a new term | 1.4 ms | 5.0 ms | 3.6 times slower |
| Index 500 documents, one by one or per 100 | 1,331 ms | 104 ms | 12.8 times faster |
| 100 repeated queries, without or with cache | 323 ms | 1.7 ms | 188 times faster |

The cache result is the best case, where every query was asked before. The prefix
search is slower right after a new term, because the terms are sorted again.

## Limitations

- Random text isn't real text, so real queries will behave differently.
- One laptop has no real network. With several computers calls would be slower, but
  shards wouldn't share a CPU.
- 20,000 documents is small. With more documents the search itself takes longer, so
  shards should help more, but this was not tested.
- Repeated runs can differ. In one run the single process was about 50% slower than
  in the others, probably because of another program, so it was repeated.
