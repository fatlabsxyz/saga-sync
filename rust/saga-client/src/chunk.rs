use std::{collections::HashSet, fmt, io::Read, ops::Range};

use alloy_primitives::{Address, B256, Bytes};
use serde::{
    Deserialize, Deserializer,
    de::{DeserializeOwned, Error as _, IgnoredAny, MapAccess, Visitor},
};
use sha2::{Digest, Sha256};

use crate::{Chunk, RecordKind, SagaError, quantity};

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

/// A record that is not a log: something derived from chain data that no log carries, such as a
/// Railgun operation. Only a stream's publisher vouches for it; unlike a log, it can't be checked
/// against an archive node.
///
/// <https://github.com/fatlabsxyz/saga-sync/blob/master/SPEC.md#34-entity-records-non-log>
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entity {
    /// The record's kind, such as `railgun-operation`, which names the payload's fields.
    pub kind: String,
    pub block_number: u64,
    /// The index of the transaction in its block.
    pub transaction_index: u64,
    /// The index of the record in its transaction.
    pub op_index: u64,
    /// The other fields, in their published order, as one compact JSON object, or `{}`.
    pub payload: String,
}

impl Entity {
    /// Decodes the payload into a type of the caller's.
    pub fn decode_payload<T: DeserializeOwned>(&self) -> Result<T, serde_json::Error> {
        serde_json::from_str(&self.payload)
    }
}

/// The fields every entity record starts with, in this order.
const ENTITY_FIELDS: [&str; 4] = ["entity", "blockNumber", "transactionIndex", "opIndex"];

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawEntityHead {
    entity: String,
    #[serde(deserialize_with = "quantity::deserialize")]
    block_number: u64,
    #[serde(deserialize_with = "quantity::deserialize")]
    transaction_index: u64,
    #[serde(deserialize_with = "quantity::deserialize")]
    op_index: u64,
}

/// A JSON object whose keys are all different, and none of them one of [`ENTITY_FIELDS`].
struct PayloadKeys;

impl<'de> Deserialize<'de> for PayloadKeys {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Keys;
        impl<'de> Visitor<'de> for Keys {
            type Value = PayloadKeys;

            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("a JSON object")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<PayloadKeys, A::Error> {
                let mut seen = HashSet::new();
                while let Some(key) = map.next_key::<String>()? {
                    if ENTITY_FIELDS.contains(&key.as_str()) || !seen.insert(key.clone()) {
                        return Err(A::Error::custom(format!("field {key:?} appears twice")));
                    }
                    map.next_value::<IgnoredAny>()?;
                }
                Ok(PayloadKeys)
            }
        }
        deserializer.deserialize_map(Keys)
    }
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

    for (record, line) in lines(chunk, content)?.enumerate() {
        let invalid = |reason: String| SagaError::InvalidRecord {
            file: chunk.file.clone(),
            record,
            reason,
        };

        // An entity record lacks the log fields, so it would fail to parse. Say what it is instead.
        if is_entity(line) {
            return Err(wrong_kind(
                chunk,
                record,
                RecordKind::Log,
                RecordKind::Entity,
            ));
        }
        let raw: RawLog = serde_json::from_slice(line).map_err(|e| invalid(e.to_string()))?;
        if raw.transaction_hash.is_some() != transaction_hashes {
            return Err(invalid(if transaction_hashes {
                "the stream declares transactionHash, but this log has none".into()
            } else {
                "transactionHash is not declared by the stream".into()
            }));
        }
        if raw.topics.len() > MAX_TOPICS {
            return Err(invalid(format!(
                "{} topics, more than {MAX_TOPICS}",
                raw.topics.len()
            )));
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

/// The EVM's limit: `LOG4` is the opcode with the most.
const MAX_TOPICS: usize = 4;

fn wrong_kind(chunk: &Chunk, record: usize, expected: RecordKind, found: RecordKind) -> SagaError {
    SagaError::WrongRecordKind {
        file: chunk.file.clone(),
        record,
        expected,
        found,
    }
}

/// The lines of a chunk, which must each end with a newline, the last included, and not be empty.
fn lines<'a>(
    chunk: &Chunk,
    content: &'a [u8],
) -> Result<impl Iterator<Item = &'a [u8]>, SagaError> {
    let invalid = |record, reason: &str| SagaError::InvalidRecord {
        file: chunk.file.clone(),
        record,
        reason: reason.into(),
    };
    if content.is_empty() {
        return Ok(None.into_iter().flatten());
    }
    let Some(body) = content.strip_suffix(b"\n") else {
        let record = content.split(|b| *b == b'\n').count() - 1;
        return Err(invalid(record, "the last line does not end with a newline"));
    };
    if let Some(record) = body.split(|b| *b == b'\n').position(<[u8]>::is_empty) {
        return Err(invalid(record, "empty line"));
    }
    Ok(Some(body.split(|b| *b == b'\n')).into_iter().flatten())
}

/// Parses and checks every entity record in the chunk, and returns those in `range`.
///
/// Each record starts with the fields `entity`, `blockNumber`, `transactionIndex` and `opIndex`,
/// in that order and canonical form. The payload that follows is opaque, but must be compact JSON
/// with no repeated field.
pub fn parse_entities(
    chunk: &Chunk,
    content: &[u8],
    range: &Range<u64>,
) -> Result<Vec<Entity>, SagaError> {
    let mut entities = Vec::new();
    let mut previous = None;

    for (record, line) in lines(chunk, content)?.enumerate() {
        let invalid = |reason: String| SagaError::InvalidRecord {
            file: chunk.file.clone(),
            record,
            reason,
        };

        if !is_entity(line) {
            // A log is the one other kind of record. Anything else is just invalid.
            return Err(if serde_json::from_slice::<RawLog>(line).is_ok() {
                wrong_kind(chunk, record, RecordKind::Entity, RecordKind::Log)
            } else {
                invalid("this is not an entity record".into())
            });
        }
        let head: RawEntityHead =
            serde_json::from_slice(line).map_err(|e| invalid(e.to_string()))?;
        let prefix = format!(
            "{{\"entity\":{},\"blockNumber\":\"{:#x}\",\"transactionIndex\":\"{:#x}\",\"opIndex\":\"{:#x}\"",
            serde_json::to_string(&head.entity).map_err(|e| invalid(e.to_string()))?,
            head.block_number,
            head.transaction_index,
            head.op_index,
        );
        let payload = match line.strip_prefix(prefix.as_bytes()) {
            Some(b"}") => "{}".to_string(),
            Some([b',', fields @ .., b'}']) => format!("{{{}}}", String::from_utf8_lossy(fields)),
            _ => {
                return Err(invalid(
                    "does not start with entity, blockNumber, transactionIndex and opIndex in \
                     canonical form"
                        .into(),
                ));
            }
        };
        if !is_compact(line) {
            return Err(invalid("not compact JSON".into()));
        }
        serde_json::from_str::<PayloadKeys>(&payload).map_err(|e| invalid(e.to_string()))?;
        if head.transaction_index > MAX_SAFE_INTEGER || head.op_index > MAX_SAFE_INTEGER {
            return Err(invalid("transactionIndex or opIndex is too large".into()));
        }
        if !(chunk.from_block..chunk.to_block).contains(&head.block_number) {
            return Err(invalid(format!(
                "block {} is outside the chunk",
                head.block_number
            )));
        }
        let position = Some((head.block_number, head.transaction_index, head.op_index));
        if position <= previous {
            return Err(invalid("out of order".into()));
        }
        previous = position;

        if range.contains(&head.block_number) {
            entities.push(Entity {
                kind: head.entity,
                block_number: head.block_number,
                transaction_index: head.transaction_index,
                op_index: head.op_index,
                payload,
            });
        }
    }

    Ok(entities)
}

/// Whether `line` has no whitespace outside its strings.
fn is_compact(line: &[u8]) -> bool {
    let (mut in_string, mut escaped) = (false, false);
    for &byte in line {
        if in_string {
            if escaped {
                escaped = false;
            } else if byte == b'\\' {
                escaped = true;
            } else if byte == b'"' {
                in_string = false;
            }
        } else if byte == b'"' {
            in_string = true;
        } else if byte.is_ascii_whitespace() {
            return false;
        }
    }
    true
}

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
            // Five topics: one more than LOG4 can emit.
            with(
                &format!(r#""topics":["0x{}"]"#, "00".repeat(32)),
                &format!(
                    r#""topics":[{}]"#,
                    vec![format!(r#""0x{}""#, "00".repeat(32)); 5].join(",")
                ),
            ),
        ] {
            assert!(
                matches!(parse(&lines, 15..16), Err(SagaError::InvalidRecord { .. })),
                "{lines:?}"
            );
        }
    }

    #[test]
    fn says_when_a_record_is_of_the_other_kind() {
        let entity = r#"{"entity":"railgun-operation","blockNumber":"0xa","transactionIndex":"0x0","opIndex":"0x0"}"#;
        for line in [
            entity.to_string(),
            log(10, 0).replace('}', r#","entity":"x"}"#),
        ] {
            assert!(
                matches!(
                    parse(&[log(10, 0), line], 0..100),
                    Err(SagaError::WrongRecordKind {
                        record: 1,
                        expected: RecordKind::Log,
                        found: RecordKind::Entity,
                        ..
                    })
                ),
                "not rejected"
            );
        }

        assert!(matches!(
            parse_entity_lines(&[log(10, 0)]),
            Err(SagaError::WrongRecordKind {
                record: 0,
                expected: RecordKind::Entity,
                found: RecordKind::Log,
                ..
            })
        ));
    }

    fn entity(block: u64, tx: u64, op: u64, payload: &str) -> String {
        format!(
            r#"{{"entity":"op","blockNumber":"{block:#x}","transactionIndex":"{tx:#x}","opIndex":"{op:#x}"{payload}}}"#
        )
    }

    fn parse_entity_lines(lines: &[String]) -> Result<Vec<Entity>, SagaError> {
        parse_entities(&chunk(b""), content(lines).as_bytes(), &(0..100))
    }

    #[test]
    fn reads_entity_records_and_their_payload() {
        #[derive(Deserialize)]
        struct Payload {
            hash: String,
        }

        let entities = parse_entity_lines(&[
            entity(10, 0, 0, ""),
            entity(10, 0, 1, r#","hash":"0x01","nested":{"list":[1,"a b"]}"#),
            entity(11, 2, 0, r#","escaped":"q\"}, x""#),
        ])
        .unwrap();
        let positions: Vec<_> = entities
            .iter()
            .map(|e| (e.block_number, e.transaction_index, e.op_index))
            .collect();
        assert_eq!(positions, [(10, 0, 0), (10, 0, 1), (11, 2, 0)]);
        assert_eq!(entities[0].payload, "{}");
        assert_eq!(
            entities[1].payload,
            r#"{"hash":"0x01","nested":{"list":[1,"a b"]}}"#
        );
        assert_eq!(entities[2].payload, r#"{"escaped":"q\"}, x"}"#);
        assert_eq!(
            entities[1].decode_payload::<Payload>().unwrap().hash,
            "0x01"
        );
    }

    #[test]
    fn rejects_invalid_entity_records() {
        for line in [
            entity(10, 0, 0, "").replace(r#""blockNumber":"0xa","#, "") + "",
            r#"{"blockNumber":"0xa","entity":"op","transactionIndex":"0x0","opIndex":"0x0"}"#
                .into(),
            entity(10, 0, 0, "").replace("0xa", "0x0a"),
            entity(10, 0, 0, r#","a":1,"a":2"#),
            entity(10, 0, 0, r#","opIndex":"0x1""#),
            entity(10, 0, 0, r#","a": 1"#),
            entity(10, 0, 0, "").replace(':', ": "),
            r#"{"blockNumber":"0xa"}"#.into(),
            entity(9, 0, 0, ""),
        ] {
            assert!(
                matches!(
                    parse_entity_lines(std::slice::from_ref(&line)),
                    Err(SagaError::InvalidRecord { .. })
                ),
                "{line}"
            );
        }
        for lines in [
            [entity(10, 1, 0, ""), entity(10, 0, 5, "")],
            [entity(10, 0, 1, ""), entity(10, 0, 1, "")],
        ] {
            assert!(parse_entity_lines(&lines).is_err(), "{lines:?}");
        }
    }

    #[test]
    fn rejects_bad_line_framing() {
        let line = log(10, 0);
        for content in [line.clone(), format!("{line}\n\n"), format!("\n{line}\n")] {
            assert!(
                matches!(
                    parse_content(&content, 0..100),
                    Err(SagaError::InvalidRecord { .. })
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
