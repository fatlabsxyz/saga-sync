//! Reads publications from a local HTTP server.
#![cfg(not(target_arch = "wasm32"))]

use std::{
    collections::{HashMap, VecDeque},
    fmt::Write as _,
    io::Write,
    sync::{Arc, Mutex},
    time::Duration,
};

use alloy_primitives::B256;
use ed25519_dalek::{Signer, SigningKey};
use flate2::{Compression, write::GzEncoder};
use saga_client::{ChunkStore, LogReader, SagaClient, SagaError, StoreError};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

#[derive(Clone)]
enum Reply {
    Body(Vec<u8>),
    /// A body without a `Content-Length`, ended by closing the connection.
    Unsized(Vec<u8>),
    Status(u16),
    /// Sends the headers, but never the body.
    Stall,
}

#[derive(Default)]
struct Files {
    /// The replies for each path. The last one is repeated.
    replies: HashMap<String, VecDeque<Reply>>,
    requests: Vec<String>,
}

struct Server {
    url: String,
    files: Arc<Mutex<Files>>,
}

impl Server {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/saga", listener.local_addr().unwrap());
        let files = Arc::new(Mutex::new(Files::default()));

        let shared = files.clone();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let files = shared.clone();
                tokio::spawn(async move {
                    let mut request = Vec::new();
                    while !request.ends_with(b"\r\n\r\n") {
                        match socket.read_u8().await {
                            Ok(byte) => request.push(byte),
                            Err(_) => return,
                        }
                    }
                    let request = String::from_utf8(request).unwrap();
                    let path = request.split(' ').nth(1).unwrap();
                    let file = path.strip_prefix("/saga/").unwrap().to_string();

                    let (head, body) = match files.lock().unwrap().reply(file) {
                        Reply::Body(body) => (
                            format!("200 OK\r\nContent-Length: {}", body.len()),
                            Some(body),
                        ),
                        Reply::Unsized(body) => ("200 OK".into(), Some(body)),
                        Reply::Status(status) => {
                            (format!("{status} Error\r\nContent-Length: 0"), Some(vec![]))
                        }
                        Reply::Stall => ("200 OK\r\nContent-Length: 10".into(), None),
                    };
                    let head = format!("HTTP/1.1 {head}\r\nConnection: close\r\n\r\n");
                    let _ = socket.write_all(head.as_bytes()).await;
                    match body {
                        // The client may hang up early, when the body is too large.
                        Some(body) => {
                            let _ = socket.write_all(&body).await;
                        }
                        None => tokio::time::sleep(Duration::from_secs(60)).await,
                    }
                });
            }
        });

        Self { url, files }
    }

    fn client(&self) -> SagaClient {
        SagaClient::new(&self.url)
            .unwrap()
            .with_http_client(reqwest::Client::builder().no_proxy().build().unwrap())
    }

    fn set(&self, file: &str, replies: impl IntoIterator<Item = Reply>) {
        let replies = replies.into_iter().collect();
        let mut files = self.files.lock().unwrap();
        files.replies.insert(file.to_string(), replies);
    }

    /// Serves the file of each chunk.
    fn publish(&self, chunks: &[&TestChunk]) {
        for chunk in chunks {
            self.set(&chunk.file, [Reply::Body(chunk.gzip.clone())]);
        }
    }

    fn requests(&self, file: &str) -> usize {
        let files = self.files.lock().unwrap();
        files.requests.iter().filter(|f| *f == file).count()
    }
}

impl Files {
    fn reply(&mut self, file: String) -> Reply {
        let reply = match self.replies.get_mut(&file) {
            Some(replies) if replies.len() > 1 => replies.pop_front().unwrap(),
            Some(replies) => replies[0].clone(),
            None => Reply::Status(404),
        };
        self.requests.push(file);
        reply
    }
}

struct TestChunk {
    file: String,
    gzip: Vec<u8>,
    entry: Value,
}

/// A chunk with one log in each of `blocks`.
fn chunk(file: &str, from: u64, to: u64, blocks: &[u64]) -> TestChunk {
    let topic = format!("0x{}", "11".repeat(32));
    let address = format!("0x{}", "22".repeat(20));
    let mut content = String::new();
    for block in blocks {
        // Canonical form: these fields, in this order (`json!` would sort them).
        writeln!(
            content,
            r#"{{"contractAddress":"{address}","eventTopic":"{topic}","topics":["{topic}"],"data":"0x","blockNumber":"{block:#x}","logIndex":"0x0"}}"#
        )
        .unwrap();
    }

    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(content.as_bytes()).unwrap();
    let gzip = encoder.finish().unwrap();

    let entry = json!({
        "fromBlock": format!("{from:#x}"),
        "toBlock": format!("{to:#x}"),
        "file": file,
        "size": format!("{:#x}", gzip.len()),
        "digest": {
            "type": "sha256",
            "data": format!("0x{}", hex::encode(Sha256::digest(content.as_bytes()))),
        },
    });
    TestChunk {
        file: file.to_string(),
        gzip,
        entry,
    }
}

fn manifest_on(chain: &str, sealed: &[&TestChunk], hot: Option<&TestChunk>) -> Vec<u8> {
    json!({
        "version": 1,
        "compression": "gzip",
        "availableProtocols": { "s": {
            "chainId": chain,
            "chunks": sealed.iter().map(|c| &c.entry).collect::<Vec<_>>(),
            "hotHead": hot.map(|c| &c.entry),
        }},
    })
    .to_string()
    .into_bytes()
}

fn manifest(sealed: &[&TestChunk], hot: Option<&TestChunk>) -> Vec<u8> {
    manifest_on("0x1", sealed, hot)
}

async fn blocks(mut reader: LogReader<'_>) -> Result<Vec<u64>, SagaError> {
    let mut blocks = Vec::new();
    while let Some(logs) = reader.next_chunk().await? {
        blocks.extend(logs.iter().map(|log| log.block_number));
    }
    Ok(blocks)
}

async fn read(client: &SagaClient, range: std::ops::Range<u64>) -> Result<Vec<u64>, SagaError> {
    let stream = client.manifest().await?.stream("s")?;
    blocks(client.read_logs(&stream, range)?).await
}

#[tokio::test]
async fn reads_only_the_chunks_and_blocks_in_range() {
    let server = Server::start().await;
    let a = chunk("a", 10, 20, &[10, 19]);
    let b = chunk("b", 20, 30, &[20, 25, 29]);
    let hot = chunk("hot", 30, 40, &[30, 39]);
    server.publish(&[&a, &b, &hot]);
    server.set("index.json", [Reply::Body(manifest(&[&a, &b], Some(&hot)))]);
    let client = server.client();

    assert_eq!(read(&client, 25..30).await.unwrap(), [25, 29]);
    assert_eq!((server.requests("a"), server.requests("hot")), (0, 0));

    assert_eq!(
        read(&client, 10..40).await.unwrap(),
        [10, 19, 20, 25, 29, 30, 39]
    );
    assert!(read(&client, 15..15).await.unwrap().is_empty());
}

#[tokio::test]
async fn a_range_that_is_not_covered_is_an_error() {
    let server = Server::start().await;
    let a = chunk("a", 10, 20, &[10]);
    server.publish(&[&a]);
    server.set("index.json", [Reply::Body(manifest(&[&a], None))]);
    let client = server.client();

    for range in [9..20, 10..21, 30..40] {
        assert!(matches!(
            read(&client, range).await,
            Err(SagaError::NotCovered { .. })
        ));
    }
    assert_eq!(server.requests("a"), 0);
}

#[tokio::test]
#[allow(clippy::single_range_in_vec_init)] // Lists of gaps, not of blocks.
async fn a_gap_only_stops_a_read_that_crosses_it() {
    let server = Server::start().await;
    let a = chunk("a", 10, 20, &[10]);
    let b = chunk("b", 25, 30, &[25, 29]);
    let hot = chunk("hot", 30, 40, &[39]);
    server.publish(&[&a, &b, &hot]);
    server.set("index.json", [Reply::Body(manifest(&[&a, &b], Some(&hot)))]);
    let client = server.client();

    assert_eq!(read(&client, 25..40).await.unwrap(), [25, 29, 39]);
    let Err(SagaError::Gap { gaps, .. }) = read(&client, 10..30).await else {
        panic!("read across the gap");
    };
    assert_eq!(gaps, [20..25]);
    // Refused before anything is downloaded.
    assert_eq!(server.requests("a"), 0);
}

#[tokio::test]
async fn required_log_fields_are_checked_up_front() {
    let server = Server::start().await;
    let a = chunk("a", 10, 20, &[10]);
    server.publish(&[&a]);
    server.set("index.json", [Reply::Body(manifest(&[&a], None))]);
    let client = server.client();
    let stream = client.manifest().await.unwrap().stream("s").unwrap();

    let reader = client.read_logs(&stream, 10..20).unwrap();
    let Err(SagaError::MissingLogFields {
        missing, declared, ..
    }) = reader.require_log_fields(&["transactionHash"])
    else {
        panic!("transactionHash isn't declared");
    };
    assert_eq!(
        (missing, declared),
        (vec!["transactionHash".to_string()], vec![])
    );
    assert_eq!(server.requests("a"), 0);

    let reader = client.read_logs(&stream, 10..20).unwrap();
    assert_eq!(
        blocks(reader.require_log_fields(&[]).unwrap())
            .await
            .unwrap(),
        [10]
    );
}

#[tokio::test]
async fn small_ranges_share_one_download() {
    let server = Server::start().await;
    let a = chunk("a", 10, 20, &[10, 15, 19]);
    server.publish(&[&a]);
    server.set("index.json", [Reply::Body(manifest(&[&a], None))]);

    let client = server.client();
    for block in 10..20 {
        read(&client, block..block + 1).await.unwrap();
    }
    assert_eq!(server.requests("a"), 1);
    assert_eq!(server.requests("index.json"), 10);

    let uncached = server.client().with_cache_size(0);
    read(&uncached, 10..12).await.unwrap();
    read(&uncached, 12..14).await.unwrap();
    assert_eq!(server.requests("a"), 3);
}

#[tokio::test]
async fn a_rewritten_hot_head_is_not_read_from_the_cache() {
    let server = Server::start().await;
    let client = server.client();

    for (hot, end, expected) in [
        (chunk("hot", 10, 20, &[10]), 20, vec![10]),
        (chunk("hot", 10, 25, &[10, 22]), 25, vec![10, 22]),
    ] {
        server.publish(&[&hot]);
        server.set("index.json", [Reply::Body(manifest(&[], Some(&hot)))]);
        assert_eq!(read(&client, 10..end).await.unwrap(), expected);
    }
}

#[tokio::test]
async fn continues_when_the_hot_head_is_replaced() {
    let a = chunk("a", 10, 20, &[10, 19]);
    let old = chunk("old", 20, 30, &[20, 29]);
    // The old hot head's blocks are now in a sealed chunk and a new hot head.
    let sealed = chunk("sealed", 20, 28, &[20]);
    let new = chunk("new", 28, 40, &[29, 35]);

    // Deleted, overwritten with other content, and cut short.
    let mut truncated = old.gzip.clone();
    truncated.truncate(15);
    for stale in [
        Reply::Status(404),
        Reply::Status(403),
        Reply::Body(new.gzip.clone()),
        Reply::Body(truncated),
    ] {
        let server = Server::start().await;
        server.publish(&[&a, &sealed, &new]);
        server.set("old", [stale]);
        server.set(
            "index.json",
            [
                Reply::Body(manifest(&[&a], Some(&old))),
                Reply::Body(manifest(&[&a, &sealed], Some(&new))),
            ],
        );

        // Nothing is skipped or repeated, and nothing after the range is returned.
        let client = server.client();
        assert_eq!(read(&client, 10..30).await.unwrap(), [10, 19, 20, 29]);
        assert_eq!(server.requests("index.json"), 2);
    }
}

#[tokio::test]
async fn a_hot_head_left_over_from_a_crash_is_not_read_twice() {
    // The publisher sealed `b` but stopped before replacing the hot head, which repeats 25 and 29.
    let a = chunk("a", 10, 20, &[10, 19]);
    let b = chunk("b", 20, 30, &[20, 25, 29]);
    let hot = chunk("hot", 25, 40, &[25, 29, 30, 39]);
    let server = Server::start().await;
    server.publish(&[&a, &b, &hot]);
    server.set("index.json", [Reply::Body(manifest(&[&a, &b], Some(&hot)))]);
    let client = server.client();

    assert_eq!(
        read(&client, 10..40).await.unwrap(),
        [10, 19, 20, 25, 29, 30, 39]
    );
    assert_eq!(read(&client, 25..35).await.unwrap(), [25, 29, 30]);
    assert_eq!(read(&client, 30..40).await.unwrap(), [30, 39]);

    // A hot head inside the sealed chunks isn't downloaded.
    let covered = chunk("covered", 25, 30, &[25, 29]);
    let server = Server::start().await;
    server.publish(&[&a, &b, &covered]);
    server.set(
        "index.json",
        [Reply::Body(manifest(&[&a, &b], Some(&covered)))],
    );
    let client = server.client();
    assert_eq!(read(&client, 10..30).await.unwrap(), [10, 19, 20, 25, 29]);
    assert_eq!(server.requests("covered"), 0);
}

#[tokio::test]
async fn a_cached_manifest_is_reused_until_it_expires() {
    let server = Server::start().await;
    let a = chunk("a", 10, 20, &[10]);
    server.publish(&[&a]);
    server.set("index.json", [Reply::Body(manifest(&[&a], None))]);

    let client = server.client();
    client.manifest().await.unwrap();
    client.manifest().await.unwrap();
    assert_eq!(server.requests("index.json"), 2);

    let client = server
        .client()
        .with_manifest_ttl(Duration::from_millis(200));
    let (first, second) = tokio::join!(client.manifest(), client.manifest());
    first.unwrap();
    second.unwrap();
    client.manifest().await.unwrap();
    assert_eq!(server.requests("index.json"), 3);

    tokio::time::sleep(Duration::from_millis(250)).await;
    client.manifest().await.unwrap();
    assert_eq!(server.requests("index.json"), 4);
}

#[tokio::test]
async fn a_failed_manifest_fetch_is_not_cached() {
    let server = Server::start().await;
    let a = chunk("a", 10, 20, &[10]);
    server.publish(&[&a]);
    server.set(
        "index.json",
        [Reply::Status(500), Reply::Body(manifest(&[&a], None))],
    );
    let client = server.client().with_manifest_ttl(Duration::from_secs(60));
    assert!(client.manifest().await.is_err());
    assert!(client.manifest().await.is_ok());
}

#[tokio::test]
async fn a_stale_hot_head_bypasses_the_cached_manifest() {
    let a = chunk("a", 10, 20, &[10, 19]);
    let old = chunk("old", 20, 30, &[20, 29]);
    let sealed = chunk("sealed", 20, 28, &[20]);
    let new = chunk("new", 28, 40, &[29, 35]);
    let server = Server::start().await;
    server.publish(&[&a, &sealed, &new]);
    server.set("old", [Reply::Status(404)]);
    server.set(
        "index.json",
        [
            Reply::Body(manifest(&[&a], Some(&old))),
            Reply::Body(manifest(&[&a, &sealed], Some(&new))),
        ],
    );

    let client = server.client().with_manifest_ttl(Duration::from_secs(60));
    assert_eq!(read(&client, 10..30).await.unwrap(), [10, 19, 20, 29]);
    // The new manifest replaced the stale one in the cache.
    assert_eq!(read(&client, 28..40).await.unwrap(), [29, 35]);
    assert_eq!(server.requests("index.json"), 2);
}

#[tokio::test]
async fn refreshes_only_once() {
    let server = Server::start().await;
    let hot = chunk("hot", 10, 20, &[10]);
    server.set("hot", [Reply::Status(404)]);
    server.set("index.json", [Reply::Body(manifest(&[], Some(&hot)))]);

    assert!(matches!(
        read(&server.client(), 10..20).await,
        Err(SagaError::Status { .. })
    ));
    assert_eq!(server.requests("index.json"), 2);
}

#[tokio::test]
async fn a_refreshed_stream_must_still_match() {
    let old = chunk("old", 10, 20, &[10]);
    let shorter = chunk("shorter", 10, 15, &[10]);

    for (refreshed, changed) in [
        (manifest_on("0x2", &[], Some(&old)), true),
        (manifest(&[], Some(&shorter)), false),
    ] {
        let server = Server::start().await;
        server.publish(&[&shorter]);
        server.set(
            "index.json",
            [
                Reply::Body(manifest(&[], Some(&old))),
                Reply::Body(refreshed),
            ],
        );
        match read(&server.client(), 10..20).await {
            Err(SagaError::StreamChanged(_)) => assert!(changed),
            Err(SagaError::NotCovered { .. }) => assert!(!changed),
            other => panic!("unexpected result {other:?}"),
        }
    }
}

#[tokio::test]
async fn a_bad_sealed_chunk_is_an_error() {
    let server = Server::start().await;
    let a = chunk("a", 10, 20, &[10]);
    let other = chunk("a", 10, 20, &[11]);
    server.publish(&[&other]);
    server.set("index.json", [Reply::Body(manifest(&[&a], None))]);
    let client = server.client();

    assert!(matches!(
        read(&client, 10..20).await,
        Err(SagaError::DigestMismatch(_))
    ));
    // Sealed chunks don't change, so there is no reason to look for a newer manifest.
    assert_eq!(server.requests("index.json"), 1);

    // The bad content was not cached.
    server.publish(&[&a]);
    assert_eq!(read(&client, 10..20).await.unwrap(), [10]);
}

#[tokio::test]
async fn a_reader_can_be_retried_after_an_error() {
    let server = Server::start().await;
    let a = chunk("a", 10, 20, &[10]);
    let b = chunk("b", 20, 30, &[20]);
    server.publish(&[&a]);
    server.set("b", [Reply::Status(500), Reply::Body(b.gzip.clone())]);
    server.set("index.json", [Reply::Body(manifest(&[&a, &b], None))]);

    let client = server.client();
    let stream = client.manifest().await.unwrap().stream("s").unwrap();
    let mut reader = client.read_logs(&stream, 10..30).unwrap();
    assert_eq!(
        reader.next_chunk().await.unwrap().unwrap()[0].block_number,
        10
    );
    assert!(reader.next_chunk().await.is_err());
    assert_eq!(blocks(reader).await.unwrap(), [20]);
}

#[tokio::test]
async fn downloads_a_few_chunks_at_once_but_returns_them_in_order() {
    let server = Server::start().await;
    let chunks: Vec<_> = (0..5)
        .map(|i| chunk(&format!("c{i}"), i * 10, (i + 1) * 10, &[i * 10]))
        .collect();
    let chunks: Vec<_> = chunks.iter().collect();
    server.publish(&chunks);
    server.set("index.json", [Reply::Body(manifest(&chunks, None))]);
    // Fails once, after the chunk before it has been returned.
    server.set(
        "c1",
        [Reply::Status(500), Reply::Body(chunks[1].gzip.clone())],
    );

    let client = server.client().with_concurrency(3);
    let stream = client.manifest().await.unwrap().stream("s").unwrap();
    let mut reader = client.read_logs(&stream, 0..50).unwrap();

    assert_eq!(
        reader.next_chunk().await.unwrap().unwrap()[0].block_number,
        0
    );
    let requested: Vec<_> = (0..5).map(|i| server.requests(&format!("c{i}"))).collect();
    assert_eq!(requested, [1, 1, 1, 0, 0]);

    assert!(reader.next_chunk().await.is_err());
    assert_eq!(blocks(reader).await.unwrap(), [10, 20, 30, 40]);
    // The third chunk was still in the cache.
    assert_eq!((server.requests("c1"), server.requests("c2")), (2, 1));
}

#[tokio::test]
async fn limits_the_download_size() {
    let server = Server::start().await;
    let mut a = chunk("a", 10, 20, &[10]);
    let client = server.client().with_max_chunk_size(1000);

    // The manifest admits the size, so nothing is downloaded.
    a.entry["size"] = json!("0x3e9");
    server.set("index.json", [Reply::Body(manifest(&[&a], None))]);
    let result = read(&client, 10..20).await;
    assert!(matches!(result, Err(SagaError::TooLarge { .. })));
    assert_eq!(server.requests("a"), 0);

    // It doesn't, with and without a `Content-Length`.
    a.entry["size"] = json!("0x1");
    server.set("index.json", [Reply::Body(manifest(&[&a], None))]);
    for reply in [Reply::Body(vec![0; 1001]), Reply::Unsized(vec![0; 100_000])] {
        server.set("a", [reply]);
        let result = read(&client, 10..20).await;
        assert!(matches!(result, Err(SagaError::TooLarge { .. })));
    }
}

#[tokio::test]
async fn a_stalled_response_times_out() {
    let server = Server::start().await;
    server.set("index.json", [Reply::Stall]);
    let client = server.client().with_timeout(Duration::from_millis(200));

    let result = tokio::time::timeout(Duration::from_secs(10), client.manifest())
        .await
        .expect("the client's own timeout comes first");
    assert!(matches!(result, Err(SagaError::Http(e)) if e.is_timeout()));
}

fn signature(key: &SigningKey, manifest: &[u8]) -> String {
    format!("0x{}", hex::encode(key.sign(manifest).to_bytes()))
}

fn envelope(key: &SigningKey, manifest: &[u8]) -> Reply {
    let entry = json!({ "alg": "ed25519", "signature": signature(key, manifest) });
    Reply::Body(
        json!({ "version": 1, "signatures": [entry] })
            .to_string()
            .into_bytes(),
    )
}

fn pinned(server: &Server, key: &SigningKey) -> SagaClient {
    let public_key = hex::encode(key.verifying_key().to_bytes());
    server.client().with_public_key(&public_key).unwrap()
}

#[tokio::test]
async fn accepts_either_signature_file() {
    let server = Server::start().await;
    let key = SigningKey::from_bytes(&[1; 32]);
    let body = manifest(&[], None);
    server.set("index.json", [Reply::Body(body.clone())]);

    server.set("index.json.sigs", [envelope(&key, &body)]);
    pinned(&server, &key).manifest().await.unwrap();
    assert_eq!(server.requests("index.json.sig"), 0);

    server.set("index.json.sigs", [Reply::Status(403)]);
    let bare = format!("{}\n", signature(&key, &body));
    server.set("index.json.sig", [Reply::Body(bare.into_bytes())]);
    pinned(&server, &key).manifest().await.unwrap();
}

#[tokio::test]
async fn a_pinned_key_makes_the_signature_mandatory() {
    let server = Server::start().await;
    let key = SigningKey::from_bytes(&[1; 32]);
    let other = SigningKey::from_bytes(&[2; 32]);
    let body = manifest(&[], None);
    server.set("index.json", [Reply::Body(body.clone())]);

    let result = pinned(&server, &key).manifest().await;
    assert!(matches!(result, Err(SagaError::MissingSignature)));
    server.client().manifest().await.unwrap();

    // An invalid envelope doesn't fall back to the bare signature.
    server.set("index.json.sigs", [envelope(&other, &body)]);
    let bare = signature(&key, &body).into_bytes();
    server.set("index.json.sig", [Reply::Body(bare)]);
    let result = pinned(&server, &key).manifest().await;
    assert!(matches!(result, Err(SagaError::InvalidSignature)));

    // An outage isn't the same as an unsigned manifest.
    server.set("index.json.sigs", [Reply::Status(500)]);
    let result = pinned(&server, &key).manifest().await;
    assert!(matches!(result, Err(SagaError::Status { .. })));
}

#[tokio::test]
async fn the_signature_is_checked_before_parsing() {
    let server = Server::start().await;
    let key = SigningKey::from_bytes(&[1; 32]);
    server.set("index.json", [Reply::Body(b"not json".to_vec())]);

    server.set("index.json.sigs", [envelope(&key, b"something else")]);
    let result = pinned(&server, &key).manifest().await;
    assert!(matches!(result, Err(SagaError::InvalidSignature)));

    server.set("index.json.sigs", [envelope(&key, b"not json")]);
    let result = pinned(&server, &key).manifest().await;
    assert!(matches!(result, Err(SagaError::InvalidManifest(_))));
}

#[tokio::test]
async fn retries_once_when_the_signature_is_for_another_manifest() {
    let key = SigningKey::from_bytes(&[1; 32]);
    let old = manifest(&[], None);
    let new = manifest_on("0x2", &[], None);

    let server = Server::start().await;
    server.set(
        "index.json",
        [Reply::Body(old.clone()), Reply::Body(new.clone())],
    );
    server.set("index.json.sigs", [envelope(&key, &new)]);
    let manifest = pinned(&server, &key).manifest().await.unwrap();
    assert_eq!(manifest.stream("s").unwrap().chain_id, Some(2));
    assert_eq!(server.requests("index.json"), 2);
}

/// A chunk store in memory, shared by every clone. `failing` makes every call fail.
#[derive(Clone, Default)]
struct MemoryStore {
    chunks: Arc<Mutex<HashMap<B256, Vec<u8>>>>,
    failing: bool,
}

#[async_trait::async_trait]
impl ChunkStore for MemoryStore {
    async fn get(&self, digest: &B256) -> Result<Option<Vec<u8>>, StoreError> {
        if self.failing {
            return Err("unavailable".into());
        }
        Ok(self.chunks.lock().unwrap().get(digest).cloned())
    }

    async fn put(&self, digest: &B256, bytes: &[u8]) -> Result<(), StoreError> {
        if self.failing {
            return Err("unavailable".into());
        }
        self.chunks.lock().unwrap().insert(*digest, bytes.to_vec());
        Ok(())
    }
}

fn digest(chunk: &TestChunk) -> B256 {
    chunk.entry["digest"]["data"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap()
}

#[tokio::test]
async fn stored_chunks_are_not_downloaded_again() {
    let server = Server::start().await;
    let a = chunk("a", 10, 20, &[10, 19]);
    let b = chunk("b", 20, 30, &[20]);
    let hot = chunk("hot", 30, 40, &[30]);
    server.publish(&[&a, &b, &hot]);
    server.set("index.json", [Reply::Body(manifest(&[&a, &b], Some(&hot)))]);
    let store = MemoryStore::default();

    let first = server.client().with_chunk_store(store.clone());
    assert_eq!(read(&first, 10..40).await.unwrap(), [10, 19, 20, 30]);
    // Sealed chunks are stored as downloaded; the hot head isn't stored.
    {
        let chunks = store.chunks.lock().unwrap();
        assert_eq!(chunks.len(), 2);
        assert_eq!(chunks[&digest(&a)], a.gzip);
        assert!(!chunks.contains_key(&digest(&hot)));
    }

    // A new client, as after a restart, only downloads the hot head.
    let second = server.client().with_chunk_store(store.clone());
    assert_eq!(read(&second, 10..40).await.unwrap(), [10, 19, 20, 30]);
    assert_eq!(
        (
            server.requests("a"),
            server.requests("b"),
            server.requests("hot")
        ),
        (1, 1, 2)
    );
}

#[tokio::test]
async fn a_bad_stored_chunk_is_downloaded_again() {
    let server = Server::start().await;
    let a = chunk("a", 10, 20, &[10]);
    server.publish(&[&a]);
    server.set("index.json", [Reply::Body(manifest(&[&a], None))]);
    let store = MemoryStore::default();
    store
        .chunks
        .lock()
        .unwrap()
        .insert(digest(&a), b"tampered".to_vec());

    let client = server.client().with_chunk_store(store.clone());
    assert_eq!(read(&client, 10..20).await.unwrap(), [10]);
    assert_eq!(server.requests("a"), 1);
    // The good copy replaces the bad one.
    assert_eq!(store.chunks.lock().unwrap()[&digest(&a)], a.gzip);
}

#[tokio::test]
async fn a_failing_store_does_not_stop_a_read() {
    let server = Server::start().await;
    let a = chunk("a", 10, 20, &[10]);
    server.publish(&[&a]);
    server.set("index.json", [Reply::Body(manifest(&[&a], None))]);
    let store = MemoryStore {
        failing: true,
        ..MemoryStore::default()
    };

    let client = server.client().with_chunk_store(store);
    assert_eq!(read(&client, 10..20).await.unwrap(), [10]);
}
