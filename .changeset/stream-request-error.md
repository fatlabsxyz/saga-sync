---
"@saga-sync/client": minor
---

`streamEvents` now throws `StreamRequestError` for a stream id the manifest doesn't have, instead of yielding nothing. The errors it already threw for an address selector that matches no stream or several, and for an `addresses` or `eventTopics` filter value the stream doesn't track, are now `StreamRequestError` too (a subclass of `Error`, with the same messages). The conformance cases cover listing, address selectors and filters, which the Rust reader now also supports.
