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

## Finding streams

```rust,no_run
# async fn example() -> Result<(), Box<dyn std::error::Error>> {
# let client = saga_client::SagaClient::new("https://example.com/saga")?;
let manifest = client.manifest().await?;

// Every key, or a family: `tornado-cash-1` matches `tornado-cash-1-eth-0.1`, not `tornado-cash-10`.
println!("{:?}", manifest.family("tornado-cash-1"));

// The one stream that tracks a contract, on chain 1.
let pool = "0x12d66f87a04a9e220743712ce6d9bb1b5616b8fc".parse()?;
let stream = manifest.stream_tracking(pool, Some(1))?;

// Only that contract's logs, and only one event.
let deposit = "0xa945e51eec50ab98c161376f0db4cf2aeba3ec92755fe2fcd388bdbbb80ff196".parse()?;
let range = stream.blocks().unwrap_or_default();
let mut reader = client
    .read_logs(&stream, range)?
    .with_addresses(&[pool])?
    .with_event_topics(&[deposit])?;
# Ok(())
# }
```

An address that no stream tracks, or that several do, is an error, and so is a filter value the
stream doesn't track: asking for the wrong thing never looks like an empty stream. Filters apply
after a chunk is checked, so every chunk in the range is still downloaded.

## What is checked

- Every chunk matches the sha256 digest in the manifest. Its logs are strictly ordered, inside the
  chunk's block range, and in canonical form, byte for byte, with one to four topics. `transactionHash`
  is present exactly when the stream declares it in `extraLogFields`; to require it, call
  `LogReader::require_log_fields(&["transactionHash"])`, which fails before anything is downloaded
  if the stream doesn't declare it. A record of the other kind (an entity record in a stream of
  logs, or the reverse) is a `SagaError::WrongRecordKind`: it means the wrong stream was picked.
- A stream's chunks don't overlap. The one exception is a hot head left over from a crash, which
  still holds blocks the sealed chunks now cover: the sealed chunks are authoritative for those
  blocks, so the hot head's records for them are dropped, and a hot head wholly inside them is not
  downloaded at all.
- A range the stream does not fully cover is an error, never a partial result. If the publisher
  skipped blocks (`Stream::gaps`), a range that crosses them is a `SagaError::Gap`, which lists them
  so they can be read from the chain instead; a range that doesn't cross them reads normally.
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
small ranges doesn't download the same chunk each time.

`SagaClient::manifest` fetches the manifest on every call. With `SagaClient::with_manifest_ttl`, a
verified manifest is reused for that long, and calls made while one is being fetched wait for it
instead of fetching their own. A reader that finds its hot head replaced still fetches the latest
manifest.

## Keeping chunks between runs

By default nothing is written to disk, so every run downloads every chunk it reads again. With
`SagaClient::with_chunk_store`, sealed chunks are kept in a `ChunkStore` and downloaded only once;
hot heads, which change every time the publisher runs, are always downloaded. `DiskStore` keeps them
in a directory, one file per chunk. On wasm, implement `ChunkStore` over the browser storage your
app already uses, such as `IndexedDB`.

```rust,no_run
# fn example() -> Result<(), Box<dyn std::error::Error>> {
use saga_client::{DiskStore, SagaClient};

let client = SagaClient::new("https://example.com/saga")?
    .with_chunk_store(DiskStore::new("saga-chunks")?);
# Ok(())
# }
```

Chunks are stored as downloaded, usually compressed, and checked against the manifest again
whenever they are read, so a store needn't be trusted: a bad entry is downloaded again and replaced,
and a store that fails is skipped. `DiskStore` never deletes anything; all of the reference
publisher's mainnet streams took 180 MiB in December 2026. Reading them all again from a warm store
took about 12 s instead of about 17 s on a fast connection, since checking the data, not
downloading it, takes most of the time.

## Entity records

Some streams hold entity records (saga-sync spec §3.4) instead of logs: data no log carries, such as
Railgun's per-transaction operations. Read them with `read_entities`, which returns each record's
kind, block, transaction index and operation index, and the rest of its fields as compact JSON in
their published order. Decode that with `Entity::decode_payload` into a type of your own.

```rust,no_run
# async fn example() -> Result<(), Box<dyn std::error::Error>> {
# let client = saga_client::SagaClient::new("https://example.com/saga")?;
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct Operation {
    nullifiers: Vec<String>,
}

let stream = client.manifest().await?.stream("railgun-1-ops")?;
let mut reader = client.read_entities(&stream, stream.blocks().unwrap_or_default())?;
while let Some(entities) = reader.next_chunk().await? {
    for entity in entities {
        let operation: Operation = entity.decode_payload()?;
        println!("{} nullifiers", operation.nullifiers.len());
    }
}
# Ok(())
# }
```

A stream holds one kind of record: `read_logs` rejects entity records, and `read_entities` rejects
logs. Entity records are only as good as their publisher: unlike a log, one can't be checked against
an archive node.

The four fixed fields must come first, in canonical form, and records must be strictly ordered by
block, transaction and operation. The payload is opaque: it must be compact JSON with no repeated
field. The TS client also requires each line to survive a `JSON.parse` and `JSON.stringify` round
trip unchanged, which rules out unusual number and escape forms that this reader accepts. A
publisher that writes with `JSON.stringify`, as the reference producer does, satisfies both.

The TS client runs the same conformance cases (`conformance/log-streams.json` at the repository
root), so the two readers accept and reject the same publications.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT),
at your option. Parts come from [kohaku-rs](https://github.com/ethereum/kohaku-rs) under the MIT
license; its notice is in `LICENSE-kohaku-rs`.

The rest of saga-sync, including the TypeScript packages, is GPL-3.0-only; only this crate is
dual-licensed.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in
this crate by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without
any additional terms or conditions.
