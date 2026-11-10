# ShardX --- Distributed Search Infrastructure

## From-Scratch Engineering and Implementation Roadmap

**Project name:** ShardX\
**Tagline:** An efficient, scalable, and fault-tolerant distributed
search engine.\
**Build approach:** Greenfield implementation --- all ShardX application
code will be written from scratch.

------------------------------------------------------------------------

## 1. Project Vision

ShardX is a distributed full-text search engine designed to demonstrate
the engineering concepts behind modern search infrastructure.

The project will implement its own:

-   Text analysis and document processing.
-   Inverted index and postings lists.
-   Query parser and search execution.
-   BM25 ranking.
-   Persistent index storage.
-   Document sharding and routing.
-   Distributed query coordination.
-   Parallel shard execution and result merging.
-   Replication and failure handling.
-   Write-ahead logging and crash recovery.
-   Query caching, metrics, and benchmarking.

ShardX will take architectural inspiration from systems such as
Elasticsearch, but it will be an educational implementation with its own
code, data structures, APIs, and documented design decisions.

> **Greenfield commitment:** Do not copy or reuse QueryBase source code
> or another search engine's implementation. QueryBase may be consulted
> only as a separate learning reference if desired. All ShardX code must
> be independently implemented. External libraries may be used for
> general-purpose tasks such as HTTP serving, testing, or serialization,
> but not as a replacement for the search engine core.

## 2. Goals and Non-Goals

### Goals

1.  Build a correct single-node search engine before distributing it.
2.  Understand and implement the data structures behind inverted
    indexing.
3.  Support useful query types and relevance ranking.
4.  Persist indexes and recover them after process restarts.
5.  Partition documents across independently operating shards.
6.  Execute searches across shards concurrently.
7.  Handle selected shard failures and replica recovery.
8.  Measure correctness, throughput, latency, storage, and resource
    usage.
9.  Maintain tests and technical documentation throughout development.

### Non-goals for the first version

-   Reimplementing all Elasticsearch features.
-   Production-grade cluster consensus or automatic rebalancing.
-   Building a general-purpose database.
-   Using Kubernetes or Kafka simply to make the project appear
    distributed.
-   Claiming production-level fault tolerance without implementing and
    testing it.
-   Optimizing before a correct baseline exists.

------------------------------------------------------------------------

## 3. Proposed Technology Stack

The initial implementation will use Python. This keeps the focus on
search algorithms, storage design, concurrency, and distributed-system
concepts. The language can be reconsidered before implementation begins.

  -----------------------------------------------------------------------
  Area                    Proposed technology     Responsibility
  ----------------------- ----------------------- -----------------------
  Core engine             Python 3.10+            Analysis, indexing,
                                                  query processing,
                                                  ranking

  API                     FastAPI                 HTTP endpoints

  Concurrency             `asyncio`               Concurrent shard
                                                  requests

  Initial persistence     Custom file-based       Index and document
                          format                  persistence

  Serialization           JSON initially; binary  Data encoding
                          format if justified     

  Testing                 pytest                  Unit, integration, and
                                                  failure tests

  Benchmarking            Python scripts          Reproducible
                                                  performance tests

  Cache                   In-memory first; Redis  Query-result caching
                          later if useful         

  Frontend                React, optional later   Search interface

  Version control         Git and GitHub          Incremental development
  -----------------------------------------------------------------------

### Dependency policy

-   Implement the analyzer, inverted index, query parser, scorer, shard
    router, coordinator, and result merger ourselves.
-   Use FastAPI for HTTP handling, not for search logic.
-   Use `asyncio` for concurrency, not as a substitute for understanding
    distributed execution.
-   Use Redis only after implementing and benchmarking a basic cache.
-   Record dependencies and versions in `pyproject.toml`.

------------------------------------------------------------------------

# 4. System Architecture

## 4.1 Final conceptual architecture

``` mermaid
flowchart TD
    Client[Client / Optional React UI] --> API[REST API]
    API --> Coordinator[Query Coordinator]
    API --> Ingest[Document Ingestion]
    Ingest --> Router[Shard Router]
    Router --> S1[Shard 1]
    Router --> S2[Shard 2]
    Router --> S3[Shard 3]
    Coordinator --> S1
    Coordinator --> S2
    Coordinator --> S3
    S1 --> Merge[Global Top-K Merge]
    S2 --> Merge
    S3 --> Merge
    Merge --> API
    S1 --> Store1[(Shard 1 Storage)]
    S2 --> Store2[(Shard 2 Storage)]
    S3 --> Store3[(Shard 3 Storage)]
```

## 4.2 Core components

  -----------------------------------------------------------------------
  Component                           Responsibility
  ----------------------------------- -----------------------------------
  Analyzer                            Converts raw text into normalized
                                      tokens

  Document model                      Represents document IDs, fields,
                                      and content

  Inverted index                      Maps terms to document postings

  Query parser                        Converts query text into a
                                      structured representation

  Search executor                     Evaluates queries against an index

  Scorer                              Computes relevance scores using
                                      BM25

  Storage engine                      Persists documents, indexes, and
                                      metadata

  Shard                               Owns an independent local index

  Shard router                        Routes documents to their owning
                                      shards

  Query coordinator                   Dispatches searches and collects
                                      responses

  Result merger                       Produces globally ranked Top-K
                                      results

  Replication manager                 Copies updates to replicas

  Recovery manager                    Restores state after process
                                      failure

  Metrics collector                   Records latency, throughput,
                                      errors, and resource use
  -----------------------------------------------------------------------

## 4.3 Development architecture versus final architecture

The system will not begin as a distributed cluster. It will evolve
through working milestones:

1.  In-process single-node engine.
2.  Persistent single-node engine.
3.  Multiple independent shard instances in one machine.
4.  Coordinator communicating with shard processes.
5.  Replicated shards and selected failure handling.
6.  Benchmarked and documented distributed prototype.

This progression keeps every stage testable and avoids introducing
distributed complexity before the core search behavior is correct.

------------------------------------------------------------------------

# 5. Detailed Implementation Roadmap

## Phase 0 --- Repository and Development Environment

**Objective:** Create a clean, independent ShardX repository.

### Tasks

1.  Create a new GitHub repository named `ShardX`.
2.  Create a local project directory.
3.  Create a Python virtual environment.
4.  Add `pyproject.toml`.
5.  Add `.gitignore`.
6.  Configure the test runner.
7.  Create the initial package and test directories.
8.  Add a README explaining the project vision and current status.
9.  Make the initial Git commit.

### Initial structure

``` text
ShardX/
│
├── shardx/
│   ├── __init__.py
│   ├── core/
│   ├── storage/
│   ├── distributed/
│   ├── api/
│   └── utils/
│
├── tests/
├── benchmarks/
├── docs/
├── examples/
├── README.md
├── pyproject.toml
└── .gitignore
```

Create modules as they become necessary; do not create empty files for
every future feature.

### Deliverable

A clean repository with an installable package, test command, and
documented setup instructions.

------------------------------------------------------------------------

## Phase 1 --- Text Analysis and Document Model

**Objective:** Build the input-processing foundation.

### 1.1 Document model

Define a document representation with:

-   Unique document ID.
-   Text content.
-   Optional metadata or fields.
-   Document length.
-   Optional creation or update metadata.

Decide which fields are indexed and which fields are stored only for
retrieval.

### 1.2 Text analyzer

Implement a deterministic analysis pipeline:

1.  Convert text to lowercase.
2.  Tokenize text.
3.  Normalize tokens.
4.  Optionally remove stop words.
5.  Optionally support stemming or lemmatization later.

Keep normalization rules explicit and testable.

### 1.3 Design decisions

Document:

-   What counts as a token?
-   How are punctuation and Unicode handled?
-   Are numbers retained?
-   Are stop words configurable?
-   Is token position preserved?
-   How are empty documents handled?

### Tests

-   Uppercase and lowercase input.
-   Punctuation.
-   Repeated terms.
-   Numbers.
-   Unicode text.
-   Empty strings.
-   Whitespace-only content.
-   Deterministic output.

### Deliverable

A tested analyzer and a stable document representation.

------------------------------------------------------------------------

## Phase 2 --- Inverted Index

**Objective:** Implement the central data structure of the search
engine.

### 2.1 Basic inverted index

Build a mapping from terms to postings lists.

Conceptual example:

``` text
"distributed" -> [doc_1, doc_4, doc_8]
"storage"     -> [doc_1, doc_3]
"systems"     -> [doc_1, doc_4, doc_9]
```

A posting should eventually contain enough information for ranking and
query evaluation.

### 2.2 Positional postings

Extend postings to store:

-   Document ID.
-   Term frequency.
-   Term positions within the document.

Conceptual representation:

``` text
term: "search"

doc_1:
    term_frequency: 2
    positions: [3, 11]

doc_4:
    term_frequency: 1
    positions: [7]
```

### 2.3 Index metadata

Maintain:

-   Total document count.
-   Document lengths.
-   Total token count.
-   Average document length.
-   Document frequency for each term.
-   Term dictionary.

### 2.4 Operations

Implement and test:

-   Add document.
-   Retrieve postings for a term.
-   Check whether a term exists.
-   Delete document.
-   Update document.
-   Retrieve index statistics.

For updates and deletions, ensure stale postings and statistics do not
produce incorrect results.

### Complexity analysis

Document expected time and space complexity for:

-   Document indexing.
-   Term lookup.
-   Postings traversal.
-   Document deletion.
-   Index updates.

### Deliverable

A correct in-memory positional inverted index with unit tests.

------------------------------------------------------------------------

## Phase 3 --- Query Parsing and Search Execution

**Objective:** Turn user queries into executable search operations.

### 3.1 Query parser

Support query types in stages:

1.  Single-term search.
2.  Multi-term search.
3.  Boolean AND.
4.  Boolean OR.
5.  Boolean NOT.
6.  Phrase search.
7.  Prefix search.
8.  Fuzzy search, if performance and correctness are manageable.

Use a structured query representation rather than mixing parsing and
index traversal.

### 3.2 Query execution

Implement the operations required by each query type.

Examples:

-   AND: intersection of postings.
-   OR: union of postings.
-   NOT: exclusion from the relevant document set.
-   Phrase: verify adjacent or ordered token positions.
-   Prefix: retrieve matching terms from the term dictionary.
-   Fuzzy: use a defined edit-distance or approximate matching strategy.

Define precedence and parentheses behavior if the query syntax supports
them.

### 3.3 Search result representation

A search result should include:

-   Document ID.
-   Relevance score.
-   Optional stored fields or document content.
-   Optional explanation of matched terms.

### Tests

-   Known expected result sets.
-   Boolean precedence.
-   Phrase matching.
-   Missing terms.
-   Empty queries.
-   Malformed queries.
-   Repeated terms.
-   Tie-breaking behavior.

### Deliverable

A functional query engine with deterministic search behavior.

------------------------------------------------------------------------

## Phase 4 --- Ranking and Top-K Retrieval

**Objective:** Rank matching documents by relevance.

### 4.1 BM25

Implement BM25 using:

-   Term frequency (TF).
-   Inverse document frequency (IDF).
-   Document length.
-   Average document length.
-   Tunable parameters `k1` and `b`.

Use a documented BM25 variant and verify the formula against
hand-calculated examples.

### 4.2 Top-K retrieval

Implement a bounded Top-K strategy using a heap or another suitable
algorithm.

Avoid sorting every matching document when only a small number of top
results are requested.

### 4.3 Ranking correctness

Test:

-   Documents with different term frequencies.
-   Short versus long documents.
-   Rare versus common terms.
-   Multiple query terms.
-   No matching documents.
-   Equal-score tie breaking.

### 4.4 Future ranking improvements

Consider field boosts, phrase boosts, and alternative ranking models
only after the baseline BM25 implementation is validated.

### Deliverable

A tested ranked search engine with BM25 and Top-K retrieval.

------------------------------------------------------------------------

## Phase 5 --- Single-Node Storage Engine

**Objective:** Persist the search engine's state across restarts.

### 5.1 Initial storage format

Start with a clearly defined file layout for:

-   Document data.
-   Inverted-index data.
-   Term dictionary.
-   Index metadata.
-   Format version.

Use a simple serialization format initially. Measure its size and
load/save performance before introducing a custom binary format.

### 5.2 Persistence operations

Implement:

-   Save index.
-   Load index.
-   Create index.
-   Open index.
-   Delete index safely.
-   Validate stored metadata.
-   Handle unsupported or corrupt formats.

### 5.3 Incremental updates

Support adding, updating, and deleting documents without rebuilding the
entire collection.

### 5.4 Storage design considerations

Document:

-   Atomicity of writes.
-   File corruption handling.
-   Format versioning.
-   Compatibility between versions.
-   Safe replacement of old index files.
-   Memory usage during loading and saving.

### Deliverable

A persistent single-node search engine that can be stopped and restarted
without losing committed data.

------------------------------------------------------------------------

## Phase 6 --- Shard Design and Document Routing

**Objective:** Partition the document collection across independent
index instances.

### 6.1 Shard abstraction

A shard should expose a small interface, such as:

-   `index_document`
-   `delete_document`
-   `search`
-   `get_stats`
-   `save`
-   `load`
-   `health`

Each shard owns its own index and storage.

### 6.2 Initial sharding strategy

Use deterministic hash-based routing:

``` python
shard_id = stable_hash(document_id) % shard_count
```

Do not use Python's built-in `hash()` for persistent routing because its
output may vary across processes.

### 6.3 Shard registry

Track:

-   Shard ID.
-   Shard endpoint or process location.
-   Shard status.
-   Shard metadata.
-   Primary and replica roles when replication is added.

### 6.4 Initial experiment

Create three independent shards and distribute a test collection across
them.

Verify:

-   Every document is routed deterministically.
-   Each document has one expected primary owner.
-   Duplicate IDs are handled consistently.
-   Each shard can save and reload independently.
-   Shard-local searches return correct results.

### 6.5 Future work

Consider consistent hashing and shard rebalancing only after
fixed-partition routing is correct.

### Deliverable

Three independently operating, persistent search shards.

------------------------------------------------------------------------

## Phase 7 --- Query Coordinator and Distributed Search

**Objective:** Search multiple shards and combine their results.

### 7.1 Query workflow

1.  Client sends a query to the coordinator.
2.  Coordinator validates and parses the query.
3.  Coordinator identifies the shards to search.
4.  Coordinator dispatches requests concurrently.
5.  Shards execute local search.
6.  Shards return candidate results and relevant metadata.
7.  Coordinator merges candidates.
8.  Coordinator returns the global Top-K results.

### 7.2 Parallel execution

Use `asyncio` to dispatch requests concurrently.

Implement:

-   Request timeouts.
-   Cancellation behavior.
-   Error propagation.
-   Partial-response policy.
-   Per-shard latency measurement.

Define whether a search fails completely or returns partial results when
a shard is unavailable.

### 7.3 Global ranking problem

**Important:** Local BM25 scores are not necessarily comparable across
shards if each shard calculates scores using only local statistics.

Define a global scoring strategy using consistent collection statistics,
including:

-   Global document count.
-   Global document frequency per term.
-   Global average document length.

Make sure shard searches use the same scoring statistics for a query.

Document how statistics are updated and what happens when they are
temporarily stale.

### 7.4 Top-K merge

Each shard returns its local top-K candidates. The coordinator merges
those candidates using a heap or suitable bounded selection algorithm.

Validate the distributed result against a single-node reference search
over the same complete dataset.

### Deliverable

A coordinator that performs concurrent multi-shard search and produces
globally ranked results.

------------------------------------------------------------------------

## Phase 8 --- Replication and Fault Tolerance

**Objective:** Keep search available and recoverable when a shard
process fails.

### 8.1 Primary-replica model

For an initial prototype, assign a primary and one replica to each
logical shard.

### 8.2 Replication

Implement:

-   Update propagation.
-   Operation identifiers.
-   Duplicate-operation handling.
-   Replication acknowledgements.
-   Replica health status.
-   Replication lag measurement.

### 8.3 Failure handling

Test:

-   Primary process stops.
-   Replica process stops.
-   Replication request times out.
-   Update is retried.
-   Process restarts after an update.
-   Coordinator receives a shard timeout.

### 8.4 Consistency policy

Start with a clearly documented synchronous acknowledgement policy. For
example, acknowledge an indexing operation only after the primary and
configured replica have durably accepted it.

Do not claim automatic leader election, strong consistency, or
production-grade failover unless those properties are actually
implemented.

A manually controlled replica promotion is an acceptable first
milestone.

### Deliverable

A replicated prototype with tested failure scenarios and documented
consistency guarantees.

------------------------------------------------------------------------

## Phase 9 --- Write-Ahead Logging and Crash Recovery

**Objective:** Recover committed operations after an unexpected process
failure.

### 9.1 Write-ahead log

Define a WAL record format containing:

-   Sequence number.
-   Operation type.
-   Document ID.
-   Operation payload.
-   Record length or framing.
-   Integrity check, if appropriate.

Persist the operation before applying it to the in-memory index.

### 9.2 Recovery process

On startup:

1.  Load the latest valid snapshot.
2.  Identify the snapshot's last applied sequence number.
3.  Read subsequent WAL records.
4.  Validate records.
5.  Replay valid committed operations.
6.  Restore index metadata.
7.  Mark the shard ready only after successful recovery.

### 9.3 Snapshots

Implement consistent snapshots to reduce replay time.

Define safe log truncation and snapshot replacement behavior. Do not
delete log records required by a replica or recovery process.

### Deliverable

A shard that can recover its committed state after a simulated crash.

------------------------------------------------------------------------

## Phase 10 --- Query Caching and Performance Optimization

**Objective:** Improve measured performance without sacrificing
correctness.

### 10.1 Cache

Start with a simple in-memory cache.

Cache keys should include all parameters that affect results, such as:

-   Normalized query.
-   Index identity or generation.
-   Result limit.
-   Filters.
-   Ranking configuration.

Implement expiration and invalidation after relevant document changes.

Introduce Redis only if a shared cache across independent processes is
useful and justified.

### 10.2 Other optimization opportunities

-   Efficient postings traversal.
-   Bounded Top-K selection.
-   Avoid unnecessary document loading.
-   Reduce serialization overhead.
-   Batch document ingestion.
-   Reuse connections where applicable.
-   Tune concurrency limits.
-   Reduce redundant shard requests where safe.

### Deliverable

A set of measured optimizations with before-and-after comparisons.

------------------------------------------------------------------------

## Phase 11 --- API and Optional Frontend

**Objective:** Expose the engine through a usable interface.

### Suggested API endpoints

  Method     Endpoint                           Purpose
  ---------- ---------------------------------- ---------------------------
  `GET`      `/health`                          Service health
  `POST`     `/indexes`                         Create an index
  `GET`      `/indexes/{name}/stats`            Retrieve index statistics
  `PUT`      `/indexes/{name}/documents/{id}`   Add or update a document
  `DELETE`   `/indexes/{name}/documents/{id}`   Delete a document
  `POST`     `/indexes/{name}/search`           Execute a search
  `POST`     `/indexes/{name}/commit`           Persist pending changes

The API should call the engine through defined interfaces. Search logic
must remain outside HTTP route handlers.

### Optional React interface

After the backend is stable, build a small interface that supports:

-   Index selection.
-   Search input.
-   Result ranking.
-   Document details.
-   Query latency display.
-   Index statistics.

The frontend is optional and should not delay the search-engine core.

### Deliverable

A documented API and, optionally, a small demonstration interface.

------------------------------------------------------------------------

## Phase 12 --- Benchmarking and Evaluation

**Objective:** Demonstrate correctness, scalability characteristics, and
performance with reproducible experiments.

### 12.1 Benchmark comparisons

1.  Single-node versus multi-shard search.
2.  Sequential versus parallel shard execution.
3.  Indexing throughput at different collection sizes.
4.  Query latency at different concurrency levels.
5.  Cache enabled versus disabled.
6.  Memory consumption and index size.
7.  Recovery time after process restart.
8.  Behavior when a shard or replica is unavailable.

### 12.2 Metrics

  Metric                Description
  --------------------- --------------------------------------------------
  Indexing throughput   Documents indexed per second
  Query throughput      Queries completed per second
  P50 latency           Median query latency
  P95 latency           Tail latency
  P99 latency           High-percentile tail latency
  Error rate            Failed requests divided by total requests
  Index size            Persistent storage used
  Memory usage          Process memory consumption
  Cache hit rate        Fraction of cacheable requests served from cache
  Recovery time         Time to restore a shard after restart

### 12.3 Benchmark methodology

-   Use the same dataset and query workload for comparable
    configurations.
-   Record hardware, OS, Python version, and dependency versions.
-   Warm up the system before timed runs.
-   Repeat trials and report the number of runs.
-   Separate indexing benchmarks from query benchmarks.
-   Test cold-cache and warm-cache behavior.
-   Record concurrency levels and dataset sizes.
-   Preserve raw benchmark results.
-   Explain unexpected results and limitations.

Do not assume that adding shards always improves latency. Network,
serialization, coordination, and merging overhead can make distributed
search slower for small workloads.

### 12.4 Correctness benchmark

For a fixed dataset and ranking configuration, compare distributed
results against a trusted single-node reference search. Verify result
membership, scores, ordering, and tie-breaking behavior.

### Deliverable

A reproducible benchmark suite, stored results, and a technical analysis
of performance trade-offs.

------------------------------------------------------------------------

# 6. Proposed Repository Structure

Create this structure progressively. It represents the intended
organization, not a requirement to create every file on day one.

``` text
ShardX/
│
├── shardx/
│   ├── __init__.py
│   │
│   ├── core/
│   │   ├── document.py
│   │   ├── analyzer.py
│   │   ├── inverted_index.py
│   │   ├── query_parser.py
│   │   ├── query_executor.py
│   │   ├── scorer.py
│   │   └── result.py
│   │
│   ├── storage/
│   │   ├── index_store.py
│   │   ├── serializer.py
│   │   ├── wal.py
│   │   ├── snapshot.py
│   │   └── recovery.py
│   │
│   ├── distributed/
│   │   ├── shard.py
│   │   ├── router.py
│   │   ├── registry.py
│   │   ├── coordinator.py
│   │   ├── merger.py
│   │   └── replication.py
│   │
│   ├── api/
│   │   ├── routes.py
│   │   └── schemas.py
│   │
│   └── utils/
│       ├── hashing.py
│       └── metrics.py
│
├── tests/
│   ├── unit/
│   ├── integration/
│   └── failure/
│
├── benchmarks/
│   ├── benchmark_indexing.py
│   ├── benchmark_queries.py
│   └── benchmark_distributed.py
│
├── docs/
│   ├── architecture.md
│   ├── design-decisions.md
│   ├── api.md
│   └── benchmarks.md
│
├── examples/
├── README.md
├── pyproject.toml
└── .gitignore
```

------------------------------------------------------------------------

# 7. Testing Strategy

Testing is required at every phase.

## 7.1 Unit tests

Test individual components:

-   Analyzer output.
-   Document validation.
-   Inverted-index insertion and deletion.
-   Postings-list operations.
-   Phrase and Boolean query behavior.
-   BM25 scoring.
-   Top-K selection.
-   Serialization and loading.
-   WAL record parsing.
-   Deterministic shard routing.
-   Result merging.

## 7.2 Integration tests

Test component interactions:

-   Index documents and retrieve them through the API.
-   Save and reload an index.
-   Search across multiple independent shards.
-   Verify globally ranked results.
-   Replicate document updates.
-   Restart a shard and verify recovery.
-   Verify cache invalidation after updates.

## 7.3 Failure tests

-   Empty query.
-   Malformed query.
-   Duplicate document ID.
-   Unknown document deletion.
-   Invalid document payload.
-   Unavailable shard.
-   Shard timeout.
-   Corrupt storage file.
-   Incomplete WAL record.
-   Repeated update delivery.
-   Partial replication failure.
-   Process termination during a write.

## 7.4 Quality gates

A phase should not be considered complete until:

1.  Its unit tests pass.
2.  Relevant integration tests pass.
3.  Its behavior is documented.
4.  Known limitations are recorded.
5.  The repository remains usable from a clean setup.

------------------------------------------------------------------------

# 8. Engineering Documentation

Maintain the following documents as the implementation evolves.

### `docs/architecture.md`

-   System overview.
-   Component responsibilities.
-   Data flow.
-   Single-node architecture.
-   Distributed architecture.
-   Storage layout.

### `docs/design-decisions.md`

For each major decision, record:

-   Problem.
-   Options considered.
-   Chosen design.
-   Reasoning.
-   Trade-offs.
-   Future alternatives.

Potential decision records include:

-   Positional postings representation.
-   Query syntax and precedence.
-   BM25 variant.
-   Persistent file format.
-   Shard routing strategy.
-   Global ranking statistics.
-   Replication acknowledgement policy.
-   Recovery procedure.

### `docs/benchmarks.md`

-   Machine and software configuration.
-   Dataset details.
-   Query workload.
-   Test methodology.
-   Raw result locations.
-   Summary tables and charts.
-   Interpretation and limitations.

------------------------------------------------------------------------

# 9. Interview Preparation

The project should prepare you to explain both implementation details
and system-level trade-offs.

  -----------------------------------------------------------------------
  Question                            Concepts to understand
  ----------------------------------- -----------------------------------
  How does an inverted index work?    Term dictionary and postings lists

  Why use positional postings?        Phrase and proximity queries

  How does BM25 work?                 TF, IDF, document length
                                      normalization

  How do you evaluate Boolean         Set operations and postings
  queries?                            traversal

  How do you find Top-K results       Heaps and bounded selection
  efficiently?                        

  How do you persist an index?        Serialization and storage formats

  How do you distribute documents?    Sharding and deterministic routing

  How do you search across shards?    Fan-out and parallel execution

  How do you merge results?           Global scoring and Top-K merging

  What happens when a shard fails?    Timeouts, replicas, partial results

  How do you recover after a crash?   WAL, snapshots, replay

  How do you prevent duplicate        Idempotency and operation IDs
  operations?                         

  How do you improve query latency?   Caching and execution optimization

  How do you measure scalability?     Throughput, tail latency, resource
                                      usage
  -----------------------------------------------------------------------

For every feature, be ready to explain its purpose, data structures,
complexity, alternatives, failure cases, tests, benchmark results, and
limitations.

------------------------------------------------------------------------

# 10. Suggested Execution Schedule

This schedule is a planning estimate. Correctness and understanding take
priority over completing every phase within a fixed number of weeks.

  Stage   Milestone                          Expected outcome
  ------- ---------------------------------- -----------------------------------
  Setup   Repository and environment         Clean greenfield project
  1       Text analysis and document model   Tested input pipeline
  2       Inverted index                     Correct in-memory index
  3       Query parser and executor          Boolean and phrase search
  4       BM25 and Top-K                     Ranked search
  5       Persistence                        Restart-safe single-node engine
  6       Sharding                           Independent index shards
  7       Coordinator                        Parallel distributed search
  8       Replication                        Tested replica behavior
  9       WAL and recovery                   Crash-recoverable shards
  10      Caching and optimization           Measured performance improvements
  11      API and optional frontend          Usable search service
  12      Benchmarking                       Reproducible evaluation

A reasonable initial target is to establish a working single-node search
engine before investing heavily in distributed features. The full
project may take longer than six weeks depending on depth and available
time.

------------------------------------------------------------------------

# 11. Resume Positioning

Resume claims must reflect completed, tested, and measured work.

### After the single-node engine is complete

Possible wording:

-   Built ShardX, a Python-based full-text search engine implementing an
    inverted index, positional postings, Boolean and phrase queries, and
    BM25 relevance ranking.
-   Implemented persistent index storage and Top-K retrieval, with
    automated tests for indexing, query execution, and recovery across
    restarts.

### After distributed search is implemented

Possible wording:

-   Extended ShardX into a distributed search architecture with
    deterministic document sharding, concurrent query fan-out, and
    global Top-K result aggregation.
-   Implemented replicated shard storage and WAL-based recovery,
    validating failure scenarios and measuring indexing throughput and
    P95 query latency.

Only use the relevant bullets after the features are genuinely
implemented. Add performance numbers only after reproducible benchmarks.

------------------------------------------------------------------------

# 12. Project Rules

1.  **Write ShardX from scratch.** Do not reuse QueryBase source code.
2.  **Understand every component.** Do not paste code without
    understanding its behavior.
3.  **Implement in layers.** Complete and test the single-node engine
    before distributed execution.
4.  **Keep the core independent.** HTTP handlers and frontend code must
    not contain search algorithms.
5.  **Test correctness before performance.** A fast incorrect search
    engine is not useful.
6.  **Test partial failures.** Distributed behavior must be evaluated
    when components fail.
7.  **Measure instead of guessing.** Do not invent performance claims.
8.  **Document trade-offs.** Every important design should have a
    rationale.
9.  **Avoid unnecessary dependencies.** Build the core algorithms and
    coordination logic yourself.
10. **Represent scope honestly.** A multi-process local prototype is not
    automatically a production-grade multi-node cluster.
11. **Use Git incrementally.** Commit coherent, tested milestones.
12. **Keep the project explainable.** Prefer a smaller, correct system
    over many incomplete features.

------------------------------------------------------------------------

# 13. First Implementation Session --- Phase 0

Start with the repository, not the inverted index.

### Checklist

-   [ ] Create a new GitHub repository named `ShardX`.
-   [ ] Create a fresh local `ShardX` directory.
-   [ ] Set up Python and a virtual environment.
-   [ ] Initialize Git.
-   [ ] Create `pyproject.toml`.
-   [ ] Configure pytest.
-   [ ] Create the initial `shardx` package.
-   [ ] Create the `tests` directory.
-   [ ] Add a basic README.
-   [ ] Run the test command from a clean environment.
-   [ ] Make the initial commit.

### First milestone acceptance criteria

The repository should:

-   Install successfully in editable mode.
-   Import the `shardx` package.
-   Run its test suite.
-   Contain no copied QueryBase implementation.
-   Explain how to set up the development environment.

### After Phase 0

Proceed to the document model and analyzer. Do not start sharding,
replication, or distributed query execution yet.

------------------------------------------------------------------------

## Final Objective

Build **ShardX --- Distributed Search Infrastructure** as an
independently implemented, tested, and benchmarked search engine.

The final result should demonstrate a clear progression from text
processing and inverted indexing to ranked retrieval, persistent
storage, distributed query execution, replication, recovery, and
performance evaluation.

The strongest outcome is not the number of technologies used. It is a
system whose internal data structures, algorithms, architectural
decisions, failure behavior, and performance characteristics you can
explain and demonstrate confidently.
