---
"@saga-sync/client": minor
---

Address-selector resolution now throws typed errors instead of plain `Error`s.

- `resolveProtocolId` / `streamEvents(selector)` throw `NotPublishedError` when no stream tracks the address and `AmbiguousStreamError` when more than one does; both carry the selector (and, for ambiguity, the candidate ids).
- These are the only resolution failures that mean "not published". Network, digest, and signature failures keep their own error types, so a consumer can `catch (e) { if (e instanceof NotPublishedError) fallbackToChain(); else throw e; }` instead of swallowing everything with a bare `catch {}`.
- Both classes are exported from the package entry point.
