---
"@saga-sync/client": minor
---

`streamEvents` takes a `kind` option to assert a stream's record kind.

- `streamEvents(target, { kind: "log" })` yields `CanonicalEvent`; `{ kind: "entity" }` yields `CanonicalEntity` (typed overloads, no cast needed). Without `kind`, behavior and the `CanonicalRecord` type are unchanged.
- A record of the other kind in any fetched chunk, in the window or not, throws the new exported `RecordKindError` (`protocolId`, `expected`, `found`). Before, a logs-only consumer skipped entity records with `isEntityRecord` (and the address/topic filters dropped them), so a consumer pointed at the wrong stream silently got an empty history.
- `kind: "entity"` combined with an address selector, `addresses` or `eventTopics` throws up front: those filters are log fields and could never match an entity.
- New exported type `RecordKind`.
