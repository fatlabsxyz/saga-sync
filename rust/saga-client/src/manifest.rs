use std::{collections::HashMap, ops::Range, sync::Arc};

use alloy_primitives::{Address, B256};
use serde::Deserialize;
use serde_json::Value;

use crate::{SagaError, quantity};

/// The list of streams a publisher offers (`index.json`).
///
/// <https://github.com/fatlabsxyz/saga-sync/blob/master/SPEC.md#31-manifest>
#[derive(Debug, Clone)]
pub struct Manifest {
    /// Streams are only parsed when asked for, so that a malformed one can't break the others.
    /// Shared, so that a cached manifest is cheap to hand out.
    streams: Arc<HashMap<String, Value>>,
}

/// A stream whose chunks are known to be in order and not to overlap, except for a hot head left
/// over from a crash. There may be gaps between them: see [`Stream::gaps`].
#[derive(Debug, Clone)]
pub struct Stream {
    pub key: String,
    pub chain_id: Option<u64>,
    pub tracked_addresses: Vec<Address>,
    pub tracked_event_topics: Vec<B256>,
    /// Whether every log of the stream carries its transaction hash (`extraLogFields`).
    pub transaction_hashes: bool,
    /// The sealed chunks, then the hot head if there is one.
    chunks: Vec<Chunk>,
    has_hot_head: bool,
}

/// A chunk of a stream, holding the events of blocks `from_block..to_block`.
#[derive(Debug, Clone)]
pub struct Chunk {
    pub from_block: u64,
    pub to_block: u64,
    pub file: String,
    /// The size of the stored, usually compressed, file.
    pub size: u64,
    /// The sha256 digest of the uncompressed content.
    pub digest: B256,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawManifest {
    compression: Option<String>,
    available_protocols: HashMap<String, Value>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawStream {
    #[serde(default, deserialize_with = "quantity::deserialize_option")]
    chain_id: Option<u64>,
    #[serde(default)]
    tracked_addresses: Vec<Address>,
    #[serde(default)]
    tracked_event_topics: Vec<B256>,
    #[serde(default)]
    extra_log_fields: Vec<String>,
    chunks: Vec<RawChunk>,
    hot_head: Option<RawChunk>,
}

/// What [`Manifest::stream_tracking`] needs from a stream, read without checking the rest.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawTracking {
    #[serde(default, deserialize_with = "quantity::deserialize_option")]
    chain_id: Option<u64>,
    #[serde(default)]
    tracked_addresses: Vec<Address>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawChunk {
    #[serde(deserialize_with = "quantity::deserialize")]
    from_block: u64,
    #[serde(deserialize_with = "quantity::deserialize")]
    to_block: u64,
    file: String,
    #[serde(deserialize_with = "quantity::deserialize")]
    size: u64,
    digest: RawDigest,
}

#[derive(Deserialize)]
struct RawDigest {
    #[serde(rename = "type")]
    kind: String,
    data: String,
}

impl Manifest {
    pub(crate) fn parse(bytes: &[u8]) -> Result<Self, SagaError> {
        let raw: RawManifest = serde_json::from_slice(bytes).map_err(SagaError::InvalidManifest)?;

        match raw.compression.as_deref() {
            None | Some("gzip" | "none") => Ok(Self {
                streams: Arc::new(raw.available_protocols),
            }),
            Some(other) => Err(SagaError::UnsupportedCompression(other.to_string())),
        }
    }

    /// The key of every stream, sorted.
    #[must_use]
    pub fn keys(&self) -> Vec<&str> {
        let mut keys: Vec<&str> = self.streams.keys().map(String::as_str).collect();
        keys.sort_unstable();
        keys
    }

    /// The keys of a family of streams, sorted: `prefix` itself and the keys that extend it by a
    /// `-` segment. `tornado-cash-1` matches `tornado-cash-1-eth-0.1`, but not `tornado-cash-10`.
    #[must_use]
    pub fn family(&self, prefix: &str) -> Vec<&str> {
        let mut keys = self.keys();
        keys.retain(|key| {
            key.strip_prefix(prefix)
                .is_some_and(|rest| rest.is_empty() || rest.starts_with('-'))
        });
        keys
    }

    /// The one stream whose `trackedAddresses` include `address`, and whose chain is `chain_id`
    /// if one is given. It's an error if no stream or several match.
    ///
    /// Only the stream's own logs from `address` are wanted, usually, so pass the address to
    /// [`LogReader::with_addresses`](crate::LogReader::with_addresses) too.
    pub fn stream_tracking(
        &self,
        address: Address,
        chain_id: Option<u64>,
    ) -> Result<Stream, SagaError> {
        let matches: Vec<&str> = self
            .keys()
            .into_iter()
            .filter(|key| {
                // A stream whose metadata can't be read doesn't match.
                RawTracking::deserialize(&self.streams[*key]).is_ok_and(|tracking| {
                    tracking.tracked_addresses.contains(&address)
                        && chain_id.is_none_or(|chain| tracking.chain_id == Some(chain))
                })
            })
            .collect();
        match matches.as_slice() {
            [key] => self.stream(key),
            [] => Err(SagaError::NoStreamTracks { address, chain_id }),
            keys => Err(SagaError::AmbiguousAddress {
                address,
                streams: keys.iter().map(ToString::to_string).collect(),
            }),
        }
    }

    /// Looks up a stream and checks its chunk list.
    pub fn stream(&self, key: &str) -> Result<Stream, SagaError> {
        let value = self
            .streams
            .get(key)
            .ok_or_else(|| SagaError::MissingStream(key.to_string()))?;

        let invalid = |reason: String| SagaError::InvalidStream {
            stream: key.to_string(),
            reason,
        };
        let raw = RawStream::deserialize(value).map_err(|e| invalid(e.to_string()))?;

        // `transactionHash` is the only optional log field.
        let transaction_hashes = match raw.extra_log_fields.as_slice() {
            [] => false,
            [field] if field == "transactionHash" => true,
            fields => return Err(invalid(format!("unsupported extraLogFields {fields:?}"))),
        };

        let mut chunks = raw
            .chunks
            .into_iter()
            .map(Chunk::try_from)
            .collect::<Result<Vec<_>, _>>()
            .map_err(invalid)?;
        // A gap is not an error until a read crosses it: see `check_covers`.
        if let Some(pair) = chunks
            .windows(2)
            .find(|pair| pair[1].from_block < pair[0].to_block)
        {
            return Err(invalid(format!(
                "a chunk ends at block {} but the next one starts at block {}",
                pair[0].to_block, pair[1].from_block
            )));
        }

        // After a crash between sealing a chunk and clearing the hot head, the hot head still
        // holds blocks that the sealed chunks cover. The sealed chunks are authoritative for
        // those blocks, so a hot head wholly inside them is ignored, and only the blocks after
        // them are read from one that reaches further (see `chunks_in`).
        let sealed_to = chunks.last().map(|chunk| chunk.to_block);
        let hot_head = raw
            .hot_head
            .map(Chunk::try_from)
            .transpose()
            .map_err(invalid)?
            .filter(|hot| sealed_to.is_none_or(|end| hot.to_block > end));
        let has_hot_head = hot_head.is_some();
        chunks.extend(hot_head);

        Ok(Stream {
            key: key.to_string(),
            chain_id: raw.chain_id,
            tracked_addresses: raw.tracked_addresses,
            tracked_event_topics: raw.tracked_event_topics,
            transaction_hashes,
            chunks,
            has_hot_head,
        })
    }
}

impl Stream {
    /// The optional fields every log of the stream carries (`extraLogFields`).
    #[must_use]
    pub fn extra_log_fields(&self) -> &'static [&'static str] {
        if self.transaction_hashes {
            &["transactionHash"]
        } else {
            &[]
        }
    }

    /// The blocks from the start of the first chunk to the end of the last one, or `None` if the
    /// stream has no chunks. Any [`gaps`](Self::gaps) are inside this range.
    #[must_use]
    pub fn blocks(&self) -> Option<Range<u64>> {
        Some(self.chunks.first()?.from_block..self.chunks.last()?.to_block)
    }

    /// The blocks between the first and the last chunk that no chunk covers, in order. A
    /// publication should have none, but a publisher may skip blocks it could not read. Reading a
    /// range that crosses one is an error ([`SagaError::Gap`]), so get those blocks elsewhere.
    #[must_use]
    pub fn gaps(&self) -> Vec<Range<u64>> {
        self.chunks
            .windows(2)
            .filter(|pair| pair[0].to_block < pair[1].from_block)
            .map(|pair| pair[0].to_block..pair[1].from_block)
            .collect()
    }

    /// An empty range needs no coverage.
    pub(crate) fn check_covers(&self, range: &Range<u64>) -> Result<(), SagaError> {
        if range.is_empty() {
            return Ok(());
        }
        let within = self
            .blocks()
            .is_some_and(|blocks| blocks.start <= range.start && range.end <= blocks.end);
        if !within {
            return Err(SagaError::NotCovered {
                stream: self.key.clone(),
                from: range.start,
                to: range.end,
            });
        }
        let gaps: Vec<Range<u64>> = self
            .gaps()
            .into_iter()
            .filter(|gap| gap.start < range.end && range.start < gap.end)
            .collect();
        if gaps.is_empty() {
            return Ok(());
        }
        Err(SagaError::Gap {
            stream: self.key.clone(),
            gaps,
        })
    }

    /// The chunks that overlap `range`, in order, and whether each one is the hot head.
    ///
    /// A hot head that overlaps the sealed chunks counts as starting where they end: the reader
    /// moves past each chunk it reads, so the hot head's records for earlier blocks are dropped.
    pub(crate) fn chunks_in(&self, range: &Range<u64>) -> impl Iterator<Item = (&Chunk, bool)> {
        self.chunks
            .iter()
            .enumerate()
            .map(|(i, chunk)| {
                let is_hot = self.has_hot_head && i + 1 == self.chunks.len();
                let start = match i.checked_sub(1) {
                    Some(previous) if is_hot => self.chunks[previous].to_block,
                    _ => chunk.from_block,
                };
                (chunk, is_hot, start)
            })
            .filter(|(chunk, _, start)| (*start).max(range.start) < chunk.to_block.min(range.end))
            .map(|(chunk, is_hot, _)| (chunk, is_hot))
    }

    /// Whether `other` is a later version of the same stream. Only the chunks may differ.
    pub(crate) fn same_source(&self, other: &Self) -> bool {
        self.key == other.key
            && self.chain_id == other.chain_id
            && self.tracked_addresses == other.tracked_addresses
            && self.tracked_event_topics == other.tracked_event_topics
            && self.transaction_hashes == other.transaction_hashes
    }
}

impl TryFrom<RawChunk> for Chunk {
    type Error = String;

    fn try_from(raw: RawChunk) -> Result<Self, String> {
        if raw.from_block > raw.to_block {
            return Err(format!("{} ends before it starts", raw.file));
        }
        // `Url` drops these as path segments, which would request the directory instead.
        if matches!(raw.file.as_str(), "" | "." | "..") {
            return Err(format!("invalid file name {:?}", raw.file));
        }
        if raw.digest.kind != "sha256" {
            return Err(format!("unsupported digest type {:?}", raw.digest.kind));
        }
        let digest = raw
            .digest
            .data
            .parse()
            .map_err(|e| format!("invalid digest for {}: {e}", raw.file))?;

        Ok(Self {
            from_block: raw.from_block,
            to_block: raw.to_block,
            file: raw.file,
            size: raw.size,
            digest,
        })
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn chunk(from: u64, to: u64) -> Value {
        json!({
            "fromBlock": format!("{from:#x}"),
            "toBlock": format!("{to:#x}"),
            "file": format!("s-[{from:#x},{to:#x}).jsonl.gz"),
            "size": "0x1",
            "digest": { "type": "sha256", "data": B256::ZERO },
        })
    }

    fn stream(entry: &Value) -> Result<Stream, SagaError> {
        let manifest = json!({ "availableProtocols": { "s": entry, "broken": 1 } });
        Manifest::parse(manifest.to_string().as_bytes())?.stream("s")
    }

    #[test]
    fn covers_sealed_chunks_and_the_hot_head() {
        let entry = json!({
            "chunks": [chunk(10, 20), chunk(20, 30)],
            "hotHead": chunk(30, 35),
        });
        let stream = stream(&entry).unwrap();
        assert_eq!(stream.blocks(), Some(10..35));

        let chunks = |range| {
            stream
                .chunks_in(&range)
                .map(|(chunk, hot)| (chunk.from_block, hot))
                .collect::<Vec<_>>()
        };
        assert_eq!(chunks(0..10), []);
        assert_eq!(chunks(19..20), [(10, false)]);
        assert_eq!(chunks(19..21), [(10, false), (20, false)]);
        assert_eq!(chunks(0..100), [(10, false), (20, false), (30, true)]);
        assert_eq!(chunks(35..40), []);
        assert_eq!(chunks(25..25), []);

        assert!(stream.check_covers(&(10..35)).is_ok());
        assert!(stream.check_covers(&(9..35)).is_err());
        assert!(stream.check_covers(&(10..36)).is_err());
        assert!(stream.check_covers(&(50..50)).is_ok());
    }

    #[test]
    fn the_last_sealed_chunk_is_not_hot() {
        let stream = stream(&json!({ "chunks": [chunk(10, 20)] })).unwrap();
        assert!(stream.chunks_in(&(10..20)).all(|(_, hot)| !hot));
    }

    #[test]
    fn an_empty_stream_covers_nothing() {
        let stream = stream(&json!({ "chunks": [] })).unwrap();
        assert_eq!(stream.blocks(), None);
        assert!(stream.check_covers(&(0..1)).is_err());
    }

    #[test]
    fn a_hot_head_starts_where_the_sealed_chunks_end() {
        // Left over from a crash: the sealed chunks already cover part of the hot head.
        let entry = json!({ "chunks": [chunk(10, 20), chunk(20, 30)], "hotHead": chunk(25, 35) });
        let overlapping = stream(&entry).unwrap();
        assert_eq!(overlapping.blocks(), Some(10..35));
        let chunks = |range| {
            overlapping
                .chunks_in(&range)
                .map(|(chunk, hot)| (chunk.from_block, hot))
                .collect::<Vec<_>>()
        };
        assert_eq!(chunks(25..30), [(20, false)]);
        assert_eq!(chunks(25..31), [(20, false), (25, true)]);
        assert_eq!(chunks(30..35), [(25, true)]);

        // One wholly inside the sealed chunks is ignored.
        for hot in [chunk(20, 30), chunk(25, 28)] {
            let covered =
                stream(&json!({ "chunks": [chunk(10, 20), chunk(20, 30)], "hotHead": hot }))
                    .unwrap();
            assert_eq!(covered.blocks(), Some(10..30));
            assert!(covered.chunks_in(&(0..100)).all(|(_, hot)| !hot));
        }
    }

    #[test]
    #[allow(clippy::single_range_in_vec_init)] // Lists of gaps, not of blocks.
    fn only_a_range_that_crosses_a_gap_is_refused() {
        let entry = json!({
            "chunks": [chunk(10, 20), chunk(25, 30), chunk(30, 40)],
            "hotHead": chunk(45, 50),
        });
        let stream = stream(&entry).unwrap();
        assert_eq!(stream.blocks(), Some(10..50));
        assert_eq!(stream.gaps(), [20..25, 40..45]);

        for range in [10..20, 25..40, 32..33, 45..50, 22..22] {
            assert!(stream.check_covers(&range).is_ok(), "{range:?}");
        }
        let gaps = |range| match stream.check_covers(&range) {
            Err(SagaError::Gap { gaps, .. }) => gaps,
            other => panic!("{range:?}: {other:?}"),
        };
        assert_eq!(gaps(19..21), [20..25]);
        assert_eq!(gaps(21..22), [20..25]);
        assert_eq!(gaps(10..50), [20..25, 40..45]);
        assert!(matches!(
            stream.check_covers(&(10..51)),
            Err(SagaError::NotCovered { .. })
        ));
    }

    #[test]
    fn rejects_overlaps_and_inverted_chunks() {
        for entry in [
            json!({ "chunks": [chunk(10, 20), chunk(19, 30)] }),
            json!({ "chunks": [chunk(10, 20)], "hotHead": chunk(30, 20) }),
            json!({ "chunks": [chunk(20, 10)] }),
        ] {
            assert!(
                matches!(stream(&entry), Err(SagaError::InvalidStream { .. })),
                "{entry}"
            );
        }
    }

    #[test]
    fn rejects_bad_digests_and_file_names() {
        let with = |pointer: &str, value: &str| {
            let mut chunk = chunk(10, 20);
            *chunk.pointer_mut(pointer).unwrap() = json!(value);
            json!({ "chunks": [chunk] })
        };
        for entry in [
            with("/digest/type", "md5"),
            with("/digest/data", "0x1234"),
            with("/file", ""),
            with("/file", ".."),
            with("/fromBlock", "0x0a"),
        ] {
            assert!(
                matches!(stream(&entry), Err(SagaError::InvalidStream { .. })),
                "{entry}"
            );
        }
    }

    #[test]
    fn a_malformed_stream_only_breaks_itself() {
        let manifest = json!({
            "availableProtocols": { "ok": { "chunks": [chunk(10, 20)] }, "broken": 1 },
        });
        let manifest = Manifest::parse(manifest.to_string().as_bytes()).unwrap();
        assert!(manifest.stream("ok").is_ok());
        assert!(matches!(
            manifest.stream("broken"),
            Err(SagaError::InvalidStream { .. })
        ));
        assert!(matches!(
            manifest.stream("missing"),
            Err(SagaError::MissingStream(_))
        ));
    }

    #[test]
    fn rejects_unknown_compression() {
        let manifest = json!({ "compression": "zstd", "availableProtocols": {} });
        assert!(matches!(
            Manifest::parse(manifest.to_string().as_bytes()),
            Err(SagaError::UnsupportedCompression(_))
        ));
    }
}
