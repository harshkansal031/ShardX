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
