---
"@saga-sync/client": patch
---

`streamEvents` no longer emits duplicates after a producer crash.

When a sealed chunk already covers part of the hot head's range (the producer sealed but died before clearing the hot head), the hot head's records below the last sealed `toBlock` are dropped: sealed is authoritative for those blocks. Before, those records were yielded twice, once from each artifact, and a consumer rebuilding a merkle tree inserted the same leaves twice.
