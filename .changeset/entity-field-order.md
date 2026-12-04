---
"@saga-sync/client": patch
---

Entity records must start with `entity`, `blockNumber`, `transactionIndex` and `opIndex`, in that order (SPEC §3.4); the client now rejects one that doesn't with a `CanonicalFormError`. Before, the order was not checked. The conformance cases now cover entity records, which the Rust reader also reads.
