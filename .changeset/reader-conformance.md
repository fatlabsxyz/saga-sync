---
"@saga-sync/client": minor
---

The client now rejects publications it used to accept, matching the Rust reader and the spec. `streamEvents` throws the new `StreamFormError` when a stream's chunks have a gap or overlap (an overlapping hot head used to yield its events twice), a chunk's range or digest is malformed, the stream declares an unknown `extraLogFields` entry, or the manifest declares a compression other than gzip. Chunk lines must be exactly their canonical bytes (SPEC §3.3): lowercase hex, minimal quantities, compact JSON, `eventTopic` equal to `topics[0]`, and a newline after every line; anything else is a `CanonicalFormError`. The shared reader cases are in `conformance/log-streams.json`.
