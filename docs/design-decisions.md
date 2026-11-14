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
