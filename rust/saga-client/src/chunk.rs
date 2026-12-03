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
///
/// Each line must be the log's canonical form, byte for byte: compact JSON with the fields in
/// order, lowercase hex and minimal quantities, and a newline after every line, the last included.
/// `transaction_hashes` is whether the stream declares `transactionHash`.
pub fn parse_logs(
    chunk: &Chunk,
    content: &[u8],
    range: &Range<u64>,
    transaction_hashes: bool,
) -> Result<Vec<Log>, SagaError> {
    let mut logs = Vec::new();
    let mut previous = None;

    if content.is_empty() {
        return Ok(logs);
    }
    let Some(body) = content.strip_suffix(b"\n") else {
        return Err(SagaError::InvalidLog {
            file: chunk.file.clone(),
            record: content.split(|b| *b == b'\n').count() - 1,
            reason: "the last line does not end with a newline".into(),
        });
    };

    for (record, line) in body.split(|b| *b == b'\n').enumerate() {
        let invalid = |reason: String| SagaError::InvalidLog {
            file: chunk.file.clone(),
            record,
            reason,
        };

        if line.is_empty() {
            return Err(invalid("empty line".into()));
        }
        let raw: RawLog = serde_json::from_slice(line).map_err(|e| {
            // An entity record lacks the log fields, so it fails here. Say what it is instead.
            invalid(if is_entity(line) {
                ENTITY.into()
            } else {
                e.to_string()
            })
        })?;
        if raw.entity.is_some() {
            return Err(invalid(ENTITY.into()));
        }
        if raw.transaction_hash.is_some() != transaction_hashes {
            return Err(invalid(if transaction_hashes {
                "the stream declares transactionHash, but this log has none".into()
            } else {
                "transactionHash is not declared by the stream".into()
            }));
        }
        if raw.topics.first() != Some(&raw.event_topic) {
            return Err(invalid("eventTopic is not the first topic".into()));
        }
        if canonical(&raw).as_bytes() != line {
            return Err(invalid("not in canonical form".into()));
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

const ENTITY: &str = "this is an entity record, and entity streams are not supported";

/// Whether `line` is an entity record (SPEC §3.4), which is told apart from a log by its `entity`
/// field.
fn is_entity(line: &[u8]) -> bool {
    #[derive(Deserialize)]
    struct Probe {
        entity: Option<IgnoredAny>,
    }
    serde_json::from_slice::<Probe>(line).is_ok_and(|probe| probe.entity.is_some())
}

/// The line a publisher writes for this log.
///
/// <https://github.com/fatlabsxyz/saga-sync/blob/master/SPEC.md#33-canonical-form-normalization>
fn canonical(raw: &RawLog) -> String {
    let topics: Vec<String> = raw
        .topics
        .iter()
        .map(|topic| format!("\"0x{}\"", hex::encode(topic)))
        .collect();
    let transaction_hash = raw
        .transaction_hash
        .map(|hash| format!(",\"transactionHash\":\"0x{}\"", hex::encode(hash)))
        .unwrap_or_default();
    format!(
        "{{\"contractAddress\":\"0x{}\",\"eventTopic\":\"0x{}\",\"topics\":[{}],\"data\":\"0x{}\",\
         \"blockNumber\":\"{:#x}\",\"logIndex\":\"{:#x}\"{}}}",
        hex::encode(raw.contract_address),
        hex::encode(raw.event_topic),
        topics.join(","),
        hex::encode(&raw.data),
        raw.block_number,
        raw.log_index,
        transaction_hash,
    )
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use flate2::{Compression, write::GzEncoder};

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

    /// A canonical log line, without its newline.
    fn log(block: u64, index: u64) -> String {
        let topic = format!("0x{}", "00".repeat(32));
        format!(
            r#"{{"contractAddress":"0x{}","eventTopic":"{topic}","topics":["{topic}"],"data":"0x1234","blockNumber":"{block:#x}","logIndex":"{index:#x}"}}"#,
            "00".repeat(20),
        )
    }

    fn content(lines: &[String]) -> String {
        lines.iter().fold(String::new(), |mut content, line| {
            content.push_str(line);
            content.push('\n');
            content
        })
    }

    fn parse(lines: &[String], range: Range<u64>) -> Result<Vec<(u64, u64)>, SagaError> {
        parse_content(&content(lines), range)
    }

    fn parse_content(content: &str, range: Range<u64>) -> Result<Vec<(u64, u64)>, SagaError> {
        let logs = parse_logs(&chunk(b""), content.as_bytes(), &range, false)?;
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
        // conformance/log-streams.json covers the rest of the canonical form.
        let with = |from: &str, to: &str| vec![log(10, 0).replace(from, to)];
        for lines in [
            vec![log(11, 0), log(10, 0)],
            vec![log(10, 1), log(10, 0)],
            vec![log(10, 0), log(10, 0)],
            vec![log(9, 0)],
            vec![log(20, 0)],
            vec![log(10, MAX_SAFE_INTEGER + 1)],
            with(r#""blockNumber":"0xa""#, r#""blockNumber":"0x0a""#),
            with(r#""data":"0x1234""#, r#""data":"0x123""#),
            with(r#""data":"0x1234""#, r#""data":"0xABCD""#),
            with(r#""data":"#, r#""data": "#),
            with("}", r#","entity":"railgun-operation"}"#),
        ] {
            assert!(
                matches!(parse(&lines, 15..16), Err(SagaError::InvalidLog { .. })),
                "{lines:?}"
            );
        }
    }

    #[test]
    fn says_when_a_line_is_an_entity_record() {
        let entity = r#"{"entity":"railgun-operation","blockNumber":"0xa","transactionIndex":"0x0","opIndex":"0x0"}"#;
        for line in [
            entity.to_string(),
            log(10, 0).replace('}', r#","entity":"x"}"#),
        ] {
            let Err(SagaError::InvalidLog { reason, .. }) = parse(&[line], 0..100) else {
                panic!("not rejected");
            };
            assert_eq!(reason, ENTITY);
        }
    }

    #[test]
    fn rejects_bad_line_framing() {
        let line = log(10, 0);
        for content in [line.clone(), format!("{line}\n\n"), format!("\n{line}\n")] {
            assert!(
                matches!(
                    parse_content(&content, 0..100),
                    Err(SagaError::InvalidLog { .. })
                ),
                "{content:?}"
            );
        }
    }

    #[test]
    fn checks_transaction_hashes_against_the_stream() {
        let hash = format!(r#","transactionHash":"0x{}"}}"#, "11".repeat(32));
        let with_hash = content(&[log(10, 0).replace('}', &hash)]);
        let without = content(&[log(10, 0)]);
        let parse = |content: &str, declared| {
            parse_logs(&chunk(b""), content.as_bytes(), &(0..100), declared)
        };

        assert_eq!(
            parse(&with_hash, true).unwrap()[0].transaction_hash,
            Some(B256::repeat_byte(0x11))
        );
        assert!(parse(&without, false).is_ok());
        assert!(parse(&with_hash, false).is_err());
        assert!(parse(&without, true).is_err());
    }
}
