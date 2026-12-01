---
"@saga-sync/client": patch
---

`streamEvents` now enforces its `[fromBlock, toBlock)` window **per event**.

Previously the window only selected chunks: a chunk straddling a bound yielded all of its events, leaving every consumer to re-filter (`blockNumber > sagaTo` style skips in privacy-pools and wallet adapters). The iterator now drops out-of-window records itself, so a bounded stream contains exactly the events in the window — no per-consumer off-by-one is possible.

Unbounded streams are unaffected, and chunk fetching is unchanged (still overlap-based, so no extra requests and no dropped in-window events).
