---
"@saga-sync/client": patch
---

`verifyChunkEvents` checks each log's byte fields (SPEC §3.3 rules 1-2).

A log record now throws `CanonicalFormError` unless `contractAddress` is a lower-case 20-byte address, `topics` holds 1 to 4 lower-case 32-byte words, `data` is lower-case hex of whole bytes, and `eventTopic` equals `topics[0]`. The spec already required all of this; the client did not check it. A mismatched `eventTopic` mattered most: the `eventTopics` filter matches on `eventTopic` while consumers decode `topics[0]`, so a filter could return a log that decodes as a different event. Entity records are unaffected.
