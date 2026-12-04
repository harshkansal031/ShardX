# Design Decisions

## 1. Project layout and dependencies

**Problem:** How to lay out the project and what to install at the start.

**Options:** Keep the package in `shardx/` or in `src/shardx/`. Install
everything now, or add libraries when they are needed.

**Choice:** `shardx/` in the root folder and no dependencies except pytest for
testing.

**Why:** It is simple, and the search engine core should only need the standard
library anyway.

**Trade-off:** Python can import `shardx` from the root folder even if it isn't
installed, which can hide packaging mistakes. The version test helps catch this.

**Later:** Move to `src/` if this causes problems. Add FastAPI when we start on
the API.

## 2. Documents and text analysis

**Problem:** Decide what a document looks like and how text becomes searchable
terms.

**Options:** Split on spaces, use a regex, or go through the text character by
character. Store positions or only the words.

**Choice:**

- Only `text` is searchable. `metadata` is just stored.
- A term is a run of letters and digits. Everything else splits words.
- Text is unicode normalized (NFKC) and casefolded. Accents are kept.
- Numbers are kept.
- Stop words can be set but are off by default. Removed ones leave a gap in the
  positions.
- Empty text is allowed and gives no terms. An empty `doc_id` is an error.
- Document length is the number of terms after analysis, so it is not stored in
  `Document`.

**Why:** Splitting on spaces would keep punctuation in the terms. A simple regex
like `\w+` breaks Hindi words, because Python doesn't count vowel signs as
letters. Positions are needed for phrase search later.

**Trade-offs:**

- `don't` becomes `don` and `t`, and `3.10` becomes `3` and `10`.
- `cafe` does not match `café`.
- Languages written without spaces, like Chinese, are not split into words.
- No stemming, so `search` does not match `searching`.

**Later:** Add stemming as an optional step.

## 3. Inverted index

**Problem:** Store which documents contain each term, and keep it correct when
documents change.

**Options:** Store postings as sorted lists or as dictionaries. When deleting,
scan the whole index, mark documents as deleted, or remember each document's
terms.

**Choice:**

- `postings` is `term -> {doc_id: [positions]}`.
- Term frequency is the length of the positions list and document frequency is
  the number of documents under the term. They are not stored separately, so
  they can't become wrong.
- `doc_terms` remembers the terms of each document, so a delete only touches
  those terms.
- An update is a delete followed by an insert.
- `add` fails if the ID exists. `update` adds the document if it doesn't.

**Complexity** (T = tokens in the document, U = unique terms in it):

| Operation | Time |
|---|---|
| Add | O(T), plus analyzing the text |
| Look up a term | O(1) on average |
| Go through postings | O(number of documents with the term) |
| Delete | O(U) |
| Update | O(U of the old version + T of the new one) |

Space is O(total tokens), because every position is stored.

**Trade-offs:** `doc_terms` uses extra memory. Dictionaries use more memory than
sorted lists, but make lookups and deletes simple. Everything is in memory, and
the index is not safe to change from several threads at once.

**Later:** Use sorted, compressed postings if memory becomes a problem.

## 4. Query syntax

**Problem:** Turn what the user types into something that can run on the index.

**Options:** Evaluate the query while reading it, or build a tree first and run
it separately.

**Choice:** A recursive descent parser builds a tree of `Term`, `Phrase`,
`Prefix`, `And`, `Or` and `Not` nodes. The executor walks the tree and works with
sets of document ids.

- Brackets go first, then `NOT`, `AND` and `OR`. Operators must be uppercase.
- Words next to each other mean OR and are treated as one group, so
  `search engine NOT java` means `(search OR engine) AND NOT java`.
- A group after a `NOT` is joined with AND, so `a NOT b c` means
  `a AND NOT b AND c`.
- A word that the analyzer splits, like `well-known`, becomes a phrase.
- Words that are only stop words or punctuation are ignored.
- An empty query gives no results. A broken query raises `QueryError`.
- Brackets can be nested 50 deep, so a bad query can't cause a recursion error.

**Why:** With a tree, the parser and executor can be tested separately.

**Trade-offs:** A prefix search checks every term in the index, which is slow
with a large vocabulary. Sets are simple but use more memory than walking through
sorted lists.

**Later:** Keep the terms sorted for faster prefix search. Add fuzzy search.

## 5. Ranking

**Problem:** Put the most relevant documents first.

**Options:** TF-IDF or BM25. Sort all the matches or only keep the best k.

**Choice:** BM25 with `k1 = 1.2` and `b = 0.75`:

```
idf   = ln(1 + (N - df + 0.5) / (df + 0.5))
score = idf * tf * (k1 + 1) / (tf + k1 * (1 - b + b * length / average_length))
```

A document's score is the sum over the query terms.

- The top k come from a heap, which takes O(n log k) instead of O(n log n).
- Equal scores are sorted by document id, compared as text (so 10 is before 2).
- Terms under a `NOT` don't add to the score.
- A phrase is scored using its separate words.
- A prefix adds a fixed 1.0.
- Repeating a word in the query changes nothing.

**Why:** BM25 limits the effect of repeating a word and takes document length
into account. The `1 +` in the idf stops common terms from getting a negative
score.

**Trade-offs:** In `a OR (b AND c)`, a document with `a` and `b` gets points for
`b` even though that part didn't match. This is simpler than tracking which part
of the query matched.

**Later:** Boost phrases or specific fields.

## 6. Storage

**Problem:** Keep the index after a restart, without breaking it if the program
crashes while saving.

**Options:** Overwrite the files directly, or write new files and switch to them.
Use JSON or a binary format. Save the postings or rebuild them from the text.

**Choice:** Every save writes a complete new `snapshot-N` folder as JSON. Then
`meta.json` is replaced in one step to point to it, and old snapshots are deleted.
The layout is described in `storage/index_store.py`.

- A crash before `meta.json` is replaced leaves the old index in use.
- Each file has a SHA-256 checksum, so damaged files are noticed when loading.
- `meta.json` has a format version. Other versions are rejected, there is no
  conversion yet.
- Postings are saved, so loading doesn't have to analyze the text again.

**Why:** Replacing one small file is the only step that has to be atomic. JSON is
easy to read and debug.

**Trade-offs:**

- Every save writes the whole index, even for a small change.
- Changes since the last save are lost in a crash (solved in 9).
- Saving needs extra memory, because each file is built in memory first.
- Folders are not synced to disk, so a power cut (not just a program crash) could
  still lose the latest save.
- Only one process should use an index folder at a time.

**Later:** Try a binary format if size or speed becomes a problem.

## 7. Sharding

**Problem:** Split the documents over several indexes and always know which one
has a document.

**Options:** Hash of the id modulo the number of shards, consistent hashing, or a
table with the location of every document.

**Choice:** `sha256(doc_id) % shard_count`, using the first 8 bytes of the hash.

- Each shard has its own index and its own folder.
- Indexing an id that already exists replaces the document.
- A shard refuses documents that belong to another shard.
- `shard.json` stores the shard id and shard count. Opening a folder with other
  values is an error.

**Why:** It needs no lookup table and spreads documents evenly. Python's `hash()`
can't be used because it changes on every run.

**Trade-offs:** Changing the number of shards means indexing everything again,
since almost every document would move.

**Later:** Consistent hashing, so fewer documents move.

## 8. Distributed search

**Problem:** Search all shards and get the same ranking as one big index.

**Options:** Let every shard score with its own numbers, keep a shared copy of
the global numbers, or collect them for every query.

**Choice:** Each search has two rounds:

1. Every shard returns its document count, token count and how many of its
   documents have each query term. The coordinator adds them up.
2. Every shard searches with those totals and returns its best k. The coordinator
   merges them into the final k.

Both rounds call the shards at the same time using `asyncio`.

- If a shard fails or times out, the others are still used and the response lists
  the failed shards. `allow_partial=False` makes it an error instead.
- If all shards fail, it is always an error.
- Shards run as separate processes and talk over HTTP (FastAPI and httpx).
- A shard handles one request at a time, because the index is not thread safe.

**Why:** A term can be rare on one shard and common on another, so scores that
use local numbers can't be compared. The best k of each shard are enough, because
a document that isn't in the top k of its own shard can't be in the overall top k.

**Trade-offs:**

- Two rounds means more waiting. The timeout is per round, so a search can take
  up to twice as long.
- If documents change between the rounds, that search uses slightly old numbers.
- When a shard is down its documents are not counted, so scores change a little.
- If a write times out, it may still have happened. Trying again is safe.
- Saving blocks the shard, so searches can time out during a big save.
- There is no login, so shards only listen on this computer.

**Later:** Cache the global numbers to skip the first round.

## 9. Write-ahead log

**Problem:** Don't lose changes made after the last snapshot.

**Options:** Save a snapshot after every change, write changes to a log now and
then, or write every change to a log before confirming it.

**Choice:** Every change is added to `wal.log` and synced to disk before it is
applied to the index and confirmed. Each line has a CRC32 checksum and a JSON
record with a sequence number. Sequence numbers go up by one.

When starting, a shard loads the snapshot, which knows the last sequence number
in it, and repeats the newer changes from the log. A snapshot is saved every
10,000 changes, and then the log is cleared.

- A last line without a line break is a write that didn't finish. It was never
  confirmed, so it is removed.
- Any other damaged line or a missing number is an error. It is better to stop
  than to silently lose data.
- If writing fails, the log is cut back to how it was and nothing is applied.
- A lock file stops two processes from using the same folder.

**Why:** Adding a line to a file is much cheaper than saving everything. If the
program crashes between saving and clearing the log, the sequence numbers show
which changes can be skipped.

**Trade-offs:** Waiting for the disk on every change is slow. Adding many
documents at once helps, because they share one sync.

**Later:** Save snapshots in the background so they don't block the shard.

## 10. Replication

**Problem:** Keep the data available when a shard process stops, without losing
changes that were confirmed.

**Options:** Confirm a change right away and copy it later, or wait for the
replica first. Switch to the replica automatically or by hand.

**Choice:** Each shard has one primary and one replica. The primary writes a
change to its log, applies it, sends it to the replica, and only confirms it when
the replica has it on disk as well.

- **Replica is down:** changes are refused, searching still works.
- **Primary is down:** searching uses the replica, changes are refused until the
  primary is back or the replica is promoted.
- **Error while writing:** the change may or may not have happened. Trying again
  is safe, because a change with a known sequence number is skipped.
- **Replica was away:** it gets the changes it missed, or a full copy if they are
  no longer in the log.
- **Promotion** is done by hand. The new primary uses a higher term, and nodes
  refuse changes from a lower term. An old primary that is still running can't
  confirm anything anymore.
- **Old primary comes back:** it can have changes that were never confirmed. The
  sequence number and term of its last change show this, and it gets a full copy.
- **Incomplete replica:** a replica that never got everything, or crashed during a
  full copy, can't be searched or promoted.

**Why:** Waiting for the replica means it is always safe to promote a synced one.
The idea of using terms comes from Raft.

**Guarantee:** A confirmed change is on two disks and survives losing one of them.
`tests/failure/test_replication.py` checks this with random crashes, lost answers
and promotions.

**Trade-offs:**

- Both copies must be running to make changes.
- This is not consensus. There is no automatic leader election, and somebody has
  to decide when to promote.
- A search can see a change just before it is confirmed. An old primary that was
  replaced but still runs can give old results if it is asked directly.
- A full copy sends the whole shard in one request.
- All processes run on one computer, so this protects against a process crash,
  not against losing the computer.

**Later:** Automatic failover with a consensus algorithm like Raft.

## 11. Cache and optimizations

**Problem:** Make common operations faster without changing the results.

**Options for the cache:** Cache in every shard or in the coordinator, in memory or
in Redis. Clear it after a change, or only let results expire.

**Choice:** The coordinator keeps up to 1,000 results in memory. The key is the
parsed query, `k` and a generation number that goes up after every change, so old
results are never found again. Results also expire after 30 seconds. Partial
results are not cached.

Other optimizations:

- **Prefix search** uses binary search in a sorted list of terms.
- **Adding many documents** sends them in batches, which share one disk sync.
- **Scoring** goes through the smaller of the matches and the term's documents.

The measurements are in [benchmarks.md](benchmarks.md).

**Why:** A cache in the coordinator avoids calling the shards at all. Redis would
only help with more than one coordinator.

**Trade-offs:**

- Any change makes the whole cache useless, so it only helps when there are more
  searches than changes.
- Changes that don't go through this coordinator are not noticed, so results can
  be up to 30 seconds old then. The same goes for a change that timed out but
  still happened later.
- The first prefix search after a new term is slower than before, because the
  terms have to be sorted again.

## 12. API

**Problem:** Use the search engine from other programs and from a browser.

**Options:** Run the shards inside the API process or as separate processes. For the
page, use React or plain HTML.

**Choice:** The API has one coordinator per index and starts the shards of that index
as separate processes. Route handlers only check the request and call the
coordinator. The page is one HTML file without a framework.

**Why:** With separate processes a shard can crash without stopping the API. The page
is so small that React would only add a build step.

**Trade-offs:**

- An index with 3 shards and replicas uses 6 processes.
- Processes that stop are not restarted automatically, `repair` has to be called.
- There is no login and no limit on the number of requests, so it shouldn't be
  reachable from the internet.
- An index can't be deleted through the API, to avoid accidents.
