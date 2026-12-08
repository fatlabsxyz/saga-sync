---
"@saga-sync/client": patch
---

`streamEvents` survives an outdated manifest snapshot whose hot head is gone.

When fetching the snapshot's hot head fails with `ChunkNotFoundError` (the producer replaced it since: the snapshot came from the CDN's 30 s cache or from `manifestTtlMs`), the stream re-fetches the manifest once, bypassing the client cache, and resumes from it where the sealed chunks left off. It never streams past the original snapshot's coverage (or the caller's `toBlock`), so it stays consistent with a `coverage()` answer from that snapshot. If the fresh manifest still names the same hot head or covers less, the original `ChunkNotFoundError` is thrown. The refreshed manifest becomes the cached snapshot. A hot head is also no longer fetched when the window ends inside sealed coverage.
