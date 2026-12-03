---
"@saga-sync/client": minor
---

`streamEvents` takes `requireLogFields` to demand optional log fields.

- `streamEvents(target, { kind: "log", requireLogFields: ["transactionHash"] })` yields `LogWith<"transactionHash">` (a `CanonicalEvent` whose `transactionHash` is present), so consumers drop their `ev.transactionHash ? … : …` branches. The type narrows only with `kind: "log"`; the runtime check applies either way.
- A field the stream's manifest does not declare in `extraLogFields` throws the new exported `MissingLogFieldsError` (`protocolId`, `missing`, `declared`) before any chunk fetch. Before, pointing a consumer at the root publication instead of `/v2` silently produced history without transaction hashes.
- Combining `requireLogFields` with `kind: "entity"` throws up front.
- New exported type `LogWith<F>`.
