# saga-client

A reader for log streams published with
[saga-sync](https://github.com/fatlabsxyz/saga-sync/blob/master/SPEC.md). It knows nothing about the
protocol that emitted the logs, and works on native and wasm targets.

```rust,no_run
# async fn example() -> Result<(), saga_client::SagaError> {
use saga_client::SagaClient;

let client = SagaClient::new("https://example.com/saga")?;
let stream = client.manifest().await?.stream("protocol-1-instance")?;

// Block ranges are half-open, as in the saga-sync spec.
let mut reader = client.read_logs(&stream, 100..200)?;
while let Some(logs) = reader.next_chunk().await? {
    println!("{} logs", logs.len());
}
# Ok(())
# }
```

## What is checked

- Every chunk matches the sha256 digest in the manifest. Its logs are strictly ordered, inside the
  chunk's block range, and in canonical form, byte for byte. `transactionHash` is present exactly
  when the stream declares it in `extraLogFields`.
- A stream's chunks have no gaps or overlaps. A range the stream does not fully cover is an error,
  never a partial result.
- With `SagaClient::with_public_key`, the manifest must carry a valid signature from that key. Keys
  are Ed25519 (32 bytes) or secp256k1 (33 or 65 bytes); secp256k1 signatures cover
  `sha256(sha256(index.json))`. Call it again to pin more keys: a signature by any one of them is
  enough, so pin only keys you trust. The signature is checked before the manifest is parsed.
  Without a key, the host is trusted.
- Responses and decompressed chunks are limited in size, and each request has a timeout.

These checks show that the data is what the publisher released, not that the publisher left nothing
out. Callers must check completeness against the chain where they can. They must also check that the
stream's chain, addresses and topics are the ones they expect.

A reader downloads up to four chunks at once (`SagaClient::with_concurrency`), but returns them in
order. Verified chunks are kept in a small in-memory cache, keyed by digest, so reading a stream in several
small ranges doesn't download the same chunk each time. Nothing is written to disk.

Entity streams (saga-sync spec §3.4) are not supported yet.

The TS client runs the same conformance cases (`conformance/log-streams.json` at the repository
root), so the two readers accept and reject the same publications.

## License

GPL-3.0-only. Parts come from [kohaku-rs](https://github.com/ethereum/kohaku-rs) under the MIT
license; its notice is in `LICENSE-kohaku-rs`.
