---
"@saga-sync/client": minor
---

One manifest snapshot per consumer round-trip.

- New `Client.coverage(target)` returns `{ protocolId, firstCoveredBlock, lastCoveredBlock }` from a single manifest fetch — the coverage answer and the selector resolution can no longer come from different publications, and `streamEvents` already read the whole window from one snapshot.
- New `ClientOptions.manifestTtlMs` (default `0`, behavior unchanged): caches fetched + verified manifest snapshots in memory per key for N ms (via an internal single-flight `SnapshotCache`). Coverage-then-stream rounds pay one manifest fetch instead of two or three; concurrent `fetchManifest` calls coalesce into one in-flight request; failures are never cached.
- Hot-head freshness is unaffected: chunk files are always re-fetched; the TTL only trades manifest staleness for consistency and fewer requests.
