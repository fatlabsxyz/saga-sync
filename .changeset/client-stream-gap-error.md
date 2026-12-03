---
"@saga-sync/client": minor
---

`streamEvents` refuses to stream across a gap.

- New typed `StreamGapError` (exported): thrown **before any chunk fetch** when the publication has a hole inside the requested window — either an interior hole in the sealed chain (`manifest.gaps()`) or a non-adjacent sealed→hot seam `[sealedTo, hotFrom)`. The error carries `protocolId` and every intersecting half-open range, so a consumer can RPC-fill exactly the missing blocks instead of trusting a silently-truncated history.
- A window that lies entirely inside a covered range still streams normally despite a distant gap; a post-crash **overlap** at the seam is not a gap (nothing is missing) and streams as before.

Motivation: neither existing consumer checked gaps, and a missing chunk silently dropped its events — privacy-pools only noticed via an expensive merkle-root mismatch, and entrypoint-style streams (no on-chain anchor) never noticed at all (SPEC §3.5).
