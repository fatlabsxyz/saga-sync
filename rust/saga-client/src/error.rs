use std::fmt;

use reqwest::StatusCode;

/// Anything that can go wrong while reading a saga-sync publication.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SagaError {
    #[error("invalid saga-sync URL: {0}")]
    InvalidUrl(String),
    #[error("invalid public key: expected a 32-byte Ed25519 or a 33- or 65-byte secp256k1 key")]
    InvalidPublicKey,
    #[error("HTTP error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("{file} returned HTTP status {status}")]
    Status { file: String, status: StatusCode },
    #[error("{file} is larger than the limit of {limit} bytes")]
    TooLarge { file: String, limit: usize },
    #[error("the manifest is not signed")]
    MissingSignature,
    #[error("the manifest has no valid signature from any configured key")]
    InvalidSignature,
    #[error("invalid manifest: {0}")]
    InvalidManifest(#[source] serde_json::Error),
    #[error("unsupported chunk compression: {0}")]
    UnsupportedCompression(String),
    #[error("the manifest has no stream {0}")]
    MissingStream(String),
    #[error("invalid stream {stream}: {reason}")]
    InvalidStream { stream: String, reason: String },
    #[error("no stream tracks {address}{}", chain_id.map(|c| format!(" on chain {c}")).unwrap_or_default())]
    NoStreamTracks {
        address: alloy_primitives::Address,
        chain_id: Option<u64>,
    },
    #[error("{address} is tracked by several streams ({}); pick one by key", streams.join(", "))]
    AmbiguousAddress {
        address: alloy_primitives::Address,
        streams: Vec<String>,
    },
    #[error("stream {stream} does not track {what}")]
    NotTracked { stream: String, what: String },
    #[error("stream {stream} does not cover blocks {from}..{to}")]
    NotCovered { stream: String, from: u64, to: u64 },
    #[error(
        "stream {stream} has no chunks for blocks {}; read around them, or get them from the chain",
        gaps.iter().map(|gap| format!("{}..{}", gap.start, gap.end)).collect::<Vec<_>>().join(", ")
    )]
    Gap {
        stream: String,
        /// Each gap the range crosses, as published: blocks no chunk covers.
        gaps: Vec<std::ops::Range<u64>>,
    },
    #[error(
        "stream {stream} does not publish {} (it declares {})",
        missing.join(", "),
        if declared.is_empty() { "none".to_string() } else { declared.join(", ") }
    )]
    MissingLogFields {
        stream: String,
        missing: Vec<String>,
        declared: Vec<String>,
    },
    #[error("stream {0} changed its source while it was being read")]
    StreamChanged(String),
    #[error("could not decompress {file}: {source}")]
    Gzip {
        file: String,
        #[source]
        source: std::io::Error,
    },
    #[error("{0} does not match its digest")]
    DigestMismatch(String),
    #[error("record {record} in {file} is {found}, not {expected}: is this the right stream?")]
    WrongRecordKind {
        file: String,
        record: usize,
        expected: RecordKind,
        found: RecordKind,
    },
    #[error("invalid record in {file}, record {record}: {reason}")]
    InvalidRecord {
        file: String,
        record: usize,
        reason: String,
    },
}

impl SagaError {
    /// Whether a hot head failing this way may only mean that the publisher has replaced it since
    /// the manifest was fetched.
    pub(crate) fn may_be_stale(&self) -> bool {
        match self {
            Self::Status { status, .. } => is_missing(*status),
            Self::DigestMismatch(_) | Self::Gzip { .. } => true,
            _ => false,
        }
    }
}

/// Object stores answer 403 for a missing object when the caller may not list the bucket.
pub(crate) fn is_missing(status: StatusCode) -> bool {
    status == StatusCode::NOT_FOUND || status == StatusCode::FORBIDDEN
}

/// What a stream holds: logs, or entity records.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordKind {
    Log,
    Entity,
}

impl fmt::Display for RecordKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Log => "a log",
            Self::Entity => "an entity record",
        })
    }
}
