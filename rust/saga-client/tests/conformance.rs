//! Runs the reader conformance cases in `conformance/log-streams.json`, which the TS client
//! (`packages/client`) also runs. See `packages/client/src/conformance.test.ts` for the format.
#![cfg(not(target_arch = "wasm32"))]

use std::{collections::HashMap, io::Write, path::PathBuf, sync::Arc};

use alloy_primitives::{Address, B256};
use flate2::{Compression, write::GzEncoder};
use saga_client::{SagaClient, SagaError};
use serde::Deserialize;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

#[derive(Deserialize)]
struct File {
    cases: Vec<Case>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Case {
    name: String,
    files: HashMap<String, Served>,
    compression: Option<String>,
    #[serde(default)]
    public_keys: Vec<String>,
    read: Option<Read>,
    list: Option<List>,
    expect: Expect,
    #[serde(default)]
    unsupported: HashMap<String, String>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Served {
    Text { text: String },
    Jsonl { jsonl: String },
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Read {
    stream: Option<String>,
    by_address: Option<ByAddress>,
    from_block: String,
    to_block: String,
    addresses: Option<Vec<Address>>,
    event_topics: Option<Vec<B256>>,
    records: Option<String>,
}

#[derive(Debug, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct EntityResult {
    entity: String,
    block_number: String,
    transaction_index: String,
    op_index: String,
    payload: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ByAddress {
    address: Address,
    chain_id: Option<String>,
}

#[derive(Deserialize)]
struct List {
    prefix: Option<String>,
}

#[derive(Debug, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
enum Expect {
    Logs(Vec<(String, String)>),
    Entities(Vec<EntityResult>),
    Keys(Vec<String>),
    Error(String),
}

/// Serves `files` under `/saga/` until the test ends. Anything else is a 404.
async fn serve(files: HashMap<String, Vec<u8>>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/saga", listener.local_addr().unwrap());
    let files = Arc::new(files);
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let files = files.clone();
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
                let name = path.strip_prefix("/saga/").unwrap();
                let name = percent_decode(name);
                let (status, body) = match files.get(&name) {
                    Some(body) => ("200 OK", body.as_slice()),
                    None => ("404 Not Found", &[][..]),
                };
                let head = format!(
                    "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = socket.write_all(head.as_bytes()).await;
                let _ = socket.write_all(body).await;
            });
        }
    });
    url
}

fn percent_decode(path: &str) -> String {
    let bytes = path.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).unwrap();
            out.push(u8::from_str_radix(hex, 16).unwrap());
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).unwrap()
}

fn gzip(bytes: &[u8]) -> Vec<u8> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(bytes).unwrap();
    encoder.finish().unwrap()
}

fn quantity(value: &str) -> u64 {
    u64::from_str_radix(value.strip_prefix("0x").unwrap(), 16).unwrap()
}

fn kind(error: &SagaError) -> &'static str {
    match error {
        SagaError::MissingSignature | SagaError::InvalidSignature => "signature",
        SagaError::InvalidManifest(_)
        | SagaError::UnsupportedCompression(_)
        | SagaError::InvalidStream { .. }
        | SagaError::Gap { .. } => "stream",
        SagaError::DigestMismatch(_)
        | SagaError::Gzip { .. }
        | SagaError::InvalidRecord { .. }
        | SagaError::WrongRecordKind { .. } => "chunk",
        SagaError::MissingStream(_)
        | SagaError::NoStreamTracks { .. }
        | SagaError::AmbiguousAddress { .. }
        | SagaError::NotTracked { .. } => "request",
        other => panic!("unexpected error kind: {other}"),
    }
}

async fn run(case: &Case) -> Expect {
    let files = case
        .files
        .iter()
        .map(|(name, served)| {
            let bytes = match served {
                Served::Text { text } => text.clone().into_bytes(),
                Served::Jsonl { jsonl } if case.compression.as_deref() == Some("none") => {
                    jsonl.clone().into_bytes()
                }
                Served::Jsonl { jsonl } => gzip(jsonl.as_bytes()),
            };
            (name.clone(), bytes)
        })
        .collect();
    let url = serve(files).await;

    let mut client = SagaClient::new(&url)
        .unwrap()
        .with_http_client(reqwest::Client::builder().no_proxy().build().unwrap());
    for key in &case.public_keys {
        client = client.with_public_key(key).unwrap();
    }

    if let Some(list) = &case.list {
        let manifest = match client.manifest().await {
            Ok(manifest) => manifest,
            Err(error) => return Expect::Error(kind(&error).to_string()),
        };
        let keys = match &list.prefix {
            Some(prefix) => manifest.family(prefix),
            None => manifest.keys(),
        };
        return Expect::Keys(keys.into_iter().map(String::from).collect());
    }

    let read = case.read.as_ref().unwrap();
    let range = quantity(&read.from_block)..quantity(&read.to_block);
    let result: Result<Expect, SagaError> = async {
        let manifest = client.manifest().await?;
        let (stream, addresses) = match &read.by_address {
            // Like the TS client, a read by address only returns that address's logs.
            Some(by) => (
                manifest.stream_tracking(by.address, by.chain_id.as_deref().map(quantity))?,
                Some(vec![by.address]),
            ),
            None => (
                manifest.stream(read.stream.as_ref().unwrap())?,
                read.addresses.clone(),
            ),
        };
        if read.records.as_deref() == Some("entities") {
            let mut reader = client.read_entities(&stream, range)?;
            let mut entities = Vec::new();
            while let Some(chunk) = reader.next_chunk().await? {
                entities.extend(chunk.into_iter().map(|e| EntityResult {
                    entity: e.kind,
                    block_number: format!("{:#x}", e.block_number),
                    transaction_index: format!("{:#x}", e.transaction_index),
                    op_index: format!("{:#x}", e.op_index),
                    payload: e.payload,
                }));
            }
            return Ok(Expect::Entities(entities));
        }
        let mut reader = client.read_logs(&stream, range)?;
        if let Some(addresses) = &addresses {
            reader = reader.with_addresses(addresses)?;
        }
        if let Some(topics) = &read.event_topics {
            reader = reader.with_event_topics(topics)?;
        }
        let mut logs = Vec::new();
        while let Some(chunk) = reader.next_chunk().await? {
            logs.extend(chunk.iter().map(|log| {
                (
                    format!("{:#x}", log.block_number),
                    format!("{:#x}", log.log_index),
                )
            }));
        }
        Ok(Expect::Logs(logs))
    }
    .await;

    match result {
        Ok(expect) => expect,
        Err(error) => Expect::Error(kind(&error).to_string()),
    }
}

#[tokio::test]
async fn conformance() {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conformance/log-streams.json");
    let file: File = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert!(!file.cases.is_empty());

    let mut failures = Vec::new();
    let mut skipped = 0;
    for case in &file.cases {
        if case.unsupported.contains_key("rust") {
            skipped += 1;
            continue;
        }
        let actual = run(case).await;
        if actual != case.expect {
            failures.push(format!(
                "{}: expected {:?}, got {actual:?}",
                case.name, case.expect
            ));
        }
    }
    assert!(
        failures.is_empty(),
        "{} of {} cases failed ({skipped} skipped):\n{}",
        failures.len(),
        file.cases.len(),
        failures.join("\n")
    );
}
