use std::{io::Read, ops::Range};

use alloy_primitives::{Address, B256, Bytes};
use serde::{Deserialize, de::IgnoredAny};
use sha2::{Digest, Sha256};

use crate::{Chunk, SagaError, quantity};

const GZIP_MAGIC: [u8; 2] = [0x1f, 0x8b];

/// In-block indices must be exact as JavaScript numbers.
const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;

/// An event log.
///
/// <https://github.com/fatlabsxyz/saga-sync/blob/master/SPEC.md#32-chunk>
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Log {
    pub address: Address,
    /// Never empty: the first topic is the event's signature hash.
    pub topics: Vec<B256>,
    pub data: Bytes,
    pub block_number: u64,
    pub log_index: u64,
    /// Only in streams that publish it.
    pub transaction_hash: Option<B256>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawLog {
    contract_address: Address,
    event_topic: B256,
    topics: Vec<B256>,
    data: Bytes,
    #[serde(deserialize_with = "quantity::deserialize")]
    block_number: u64,
    #[serde(deserialize_with = "quantity::deserialize")]
    log_index: u64,
    transaction_hash: Option<B256>,
    /// Only entity records have this.
    entity: Option<IgnoredAny>,
}

/// Decompresses a chunk, up to `limit` bytes, and checks its digest.
pub fn decode(chunk: &Chunk, bytes: Vec<u8>, limit: usize) -> Result<Vec<u8>, SagaError> {
    // Not every file is still compressed here. Publishers may store it as plain JSONL, and the HTTP
    // client has already decompressed it if the host sent `Content-Encoding: gzip`.
    let content = if bytes.starts_with(&GZIP_MAGIC) {
        let mut content = Vec::new();
        flate2::read::GzDecoder::new(bytes.as_slice())
            .take(limit as u64 + 1)
            .read_to_end(&mut content)
            .map_err(|source| SagaError::Gzip {
                file: chunk.file.clone(),
                source,
            })?;
        content
    } else {
        bytes
    };

    if content.len() > limit {
        return Err(SagaError::TooLarge {
            file: chunk.file.clone(),
            limit,
        });
    }
    if Sha256::digest(&content)[..] != chunk.digest[..] {
        return Err(SagaError::DigestMismatch(chunk.file.clone()));
    }
    Ok(content)
}

/// Parses and checks every log in the chunk, and returns those in `range`.
pub fn parse_logs(
    chunk: &Chunk,
    content: &[u8],
    range: &Range<u64>,
) -> Result<Vec<Log>, SagaError> {
    let mut logs = Vec::new();
    let mut previous = None;

    let lines = content.split(|b| *b == b'\n').filter(|l| !l.is_empty());
    for (record, line) in lines.enumerate() {
        let invalid = |reason: String| SagaError::InvalidLog {
            file: chunk.file.clone(),
            record,
            reason,
        };

        let raw: RawLog = serde_json::from_slice(line).map_err(|e| invalid(e.to_string()))?;
        if raw.entity.is_some() {
            return Err(invalid("this is an entity record".into()));
        }
        if raw.topics.first() != Some(&raw.event_topic) {
            return Err(invalid("eventTopic is not the first topic".into()));
        }
        if raw.log_index > MAX_SAFE_INTEGER {
            return Err(invalid(format!("logIndex {} is too large", raw.log_index)));
        }
        if !(chunk.from_block..chunk.to_block).contains(&raw.block_number) {
            return Err(invalid(format!(
                "block {} is outside the chunk",
                raw.block_number
            )));
        }
        let position = Some((raw.block_number, raw.log_index));
        if position <= previous {
            return Err(invalid("out of order".into()));
        }
        previous = position;

        if range.contains(&raw.block_number) {
            logs.push(Log {
                address: raw.contract_address,
                topics: raw.topics,
                data: raw.data,
                block_number: raw.block_number,
                log_index: raw.log_index,
                transaction_hash: raw.transaction_hash,
            });
        }
    }

    Ok(logs)
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use flate2::{Compression, write::GzEncoder};
    use serde_json::{Value, json};

    use super::*;

    fn gzip(bytes: &[u8]) -> Vec<u8> {
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(bytes).unwrap();
        encoder.finish().unwrap()
    }

    fn chunk(content: &[u8]) -> Chunk {
        Chunk {
            from_block: 10,
            to_block: 20,
            file: "chunk".into(),
            size: 0,
            digest: B256::from_slice(&Sha256::digest(content)),
        }
    }

    fn log(block: u64, index: u64) -> Value {
        json!({
            "contractAddress": Address::ZERO,
            "eventTopic": B256::ZERO,
            "topics": [B256::ZERO],
            "data": "0x1234",
            "blockNumber": format!("{block:#x}"),
            "logIndex": format!("{index:#x}"),
        })
    }

    fn parse(logs: &[Value], range: Range<u64>) -> Result<Vec<(u64, u64)>, SagaError> {
        let lines: Vec<_> = logs.iter().map(Value::to_string).collect();
        let content = lines.join("\n");
        let logs = parse_logs(&chunk(b""), content.as_bytes(), &range)?;
        Ok(logs
            .iter()
            .map(|log| (log.block_number, log.log_index))
            .collect())
    }

    #[test]
    fn decodes_compressed_plain_and_empty_chunks() {
        for content in [b"content".as_slice(), b""] {
            let chunk = chunk(content);
            assert_eq!(decode(&chunk, gzip(content), 7).unwrap(), content);
            assert_eq!(decode(&chunk, content.to_vec(), 7).unwrap(), content);
        }
    }

    #[test]
    fn rejects_the_wrong_content() {
        assert!(matches!(
            decode(&chunk(b"content"), gzip(b"changed"), 100),
            Err(SagaError::DigestMismatch(_))
        ));

        let mut truncated = gzip(b"content");
        truncated.truncate(12);
        assert!(matches!(
            decode(&chunk(b"content"), truncated, 100),
            Err(SagaError::Gzip { .. })
        ));
    }

    #[test]
    fn limits_the_decompressed_size() {
        let content = vec![0; 1_000_000];
        let compressed = gzip(&content);
        assert!(compressed.len() < 10_000);
        assert!(matches!(
            decode(&chunk(&content), compressed, 10_000),
            Err(SagaError::TooLarge { .. })
        ));
    }

    #[test]
    fn returns_the_logs_in_range() {
        let logs = [log(10, 5), log(11, 0), log(11, 1), log(19, 0)];
        assert_eq!(
            parse(&logs, 0..100).unwrap(),
            [(10, 5), (11, 0), (11, 1), (19, 0)]
        );
        assert_eq!(parse(&logs, 11..19).unwrap(), [(11, 0), (11, 1)]);
        assert_eq!(parse(&[], 0..100).unwrap(), []);
    }

    #[test]
    fn rejects_invalid_logs_even_outside_the_range() {
        let with = |field: &str, value: Value| {
            let mut log = log(10, 0);
            log[field] = value;
            vec![log]
        };
        for logs in [
            vec![log(11, 0), log(10, 0)],
            vec![log(10, 1), log(10, 0)],
            vec![log(10, 0), log(10, 0)],
            vec![log(9, 0)],
            vec![log(20, 0)],
            vec![log(10, MAX_SAFE_INTEGER + 1)],
            with("eventTopic", json!(B256::repeat_byte(1))),
            with("topics", json!([])),
            with("blockNumber", json!("0x0a")),
            with("data", json!("0x123")),
            with("entity", json!("railgun-operation")),
        ] {
            assert!(
                matches!(parse(&logs, 15..16), Err(SagaError::InvalidLog { .. })),
                "{logs:?}"
            );
        }
    }
}
