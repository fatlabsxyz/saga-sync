use std::{
    collections::VecDeque,
    marker::PhantomData,
    ops::Range,
    sync::{Arc, Mutex, PoisonError},
};

use alloy_primitives::{Address, B256};
use futures::{StreamExt, future::join_all};
use reqwest::Url;
use tracing::{debug, warn};
use web_time::{Duration, Instant};

use crate::{
    Chunk, Entity, Log, Manifest, SagaError, Stream,
    cache::ChunkCache,
    chunk::{decode, parse_entities, parse_logs},
    error::is_missing,
    signature::{self, PublicKey},
    store::ChunkStore,
};

const MANIFEST: &str = "index.json";
const SIGNATURES: &str = "index.json.sigs";
const SIGNATURE: &str = "index.json.sig";

const MAX_MANIFEST_SIZE: usize = 16 * 1024 * 1024;
const MAX_SIGNATURE_SIZE: usize = 64 * 1024;
const DEFAULT_MAX_CHUNK_SIZE: usize = 64 * 1024 * 1024;
const DEFAULT_CACHE_SIZE: usize = 32 * 1024 * 1024;
const DEFAULT_CONCURRENCY: usize = 4;
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(60);
/// The manifest and its signatures are small. Waiting longer only delays the caller's fallback.
const MAX_MANIFEST_TIMEOUT: Duration = Duration::from_secs(15);

/// Reads the streams published at a saga-sync URL.
pub struct SagaClient {
    http: reqwest::Client,
    base_url: Url,
    /// A manifest must be signed by one of these, unless there are none.
    public_keys: Vec<PublicKey>,
    timeout: Duration,
    max_chunk_size: usize,
    concurrency: usize,
    cache: Mutex<ChunkCache>,
    store: Option<Arc<dyn ChunkStore>>,
    /// How long a verified manifest is reused. Zero, the default, fetches it every time.
    manifest_ttl: Duration,
    /// The last verified manifest and when it was requested. An async lock, so that callers
    /// waiting on a fetch in progress share its result instead of each making their own.
    manifest_cache: futures::lock::Mutex<Option<(Instant, Manifest)>>,
}

impl SagaClient {
    /// `base_url` is the directory that holds `index.json`.
    pub fn new(base_url: &str) -> Result<Self, SagaError> {
        let url =
            Url::parse(base_url).map_err(|e| SagaError::InvalidUrl(format!("{base_url}: {e}")))?;
        if !matches!(url.scheme(), "http" | "https") {
            return Err(SagaError::InvalidUrl(format!(
                "{base_url}: expected http or https"
            )));
        }

        Ok(Self {
            http: reqwest::Client::new(),
            base_url: url,
            public_keys: Vec::new(),
            timeout: DEFAULT_TIMEOUT,
            max_chunk_size: DEFAULT_MAX_CHUNK_SIZE,
            concurrency: DEFAULT_CONCURRENCY,
            cache: Mutex::new(ChunkCache::new(DEFAULT_CACHE_SIZE)),
            store: None,
            manifest_ttl: Duration::ZERO,
            manifest_cache: futures::lock::Mutex::new(None),
        })
    }

    /// Sets the HTTP client, for example to use a proxy.
    #[must_use]
    pub fn with_http_client(mut self, http: reqwest::Client) -> Self {
        self.http = http;
        self
    }

    /// Requires manifests to be signed by this hex-encoded key: Ed25519 (32 bytes) or secp256k1
    /// (33 or 65 bytes). Call it again to pin more keys; a signature by any one of them is enough,
    /// so the manifest is only as safe as the weakest key pinned.
    ///
    /// Get the key from someone you trust. The one published next to a signature proves nothing.
    pub fn with_public_key(mut self, public_key: &str) -> Result<Self, SagaError> {
        self.public_keys
            .push(PublicKey::parse(public_key).ok_or(SagaError::InvalidPublicKey)?);
        Ok(self)
    }

    /// Sets how long each request may take, including its body. The default is 60 seconds. Requests
    /// for the manifest and its signatures never take more than 15.
    #[must_use]
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Sets the largest chunk to accept, before and after decompression. The default is 64 MiB.
    #[must_use]
    pub fn with_max_chunk_size(mut self, bytes: usize) -> Self {
        self.max_chunk_size = bytes;
        self
    }

    /// Sets how many chunks a reader downloads at once. The default is 4, and the minimum is 1.
    ///
    /// A reader holds up to this many uncompressed chunks in memory, on top of the cache.
    #[must_use]
    pub fn with_concurrency(mut self, chunks: usize) -> Self {
        self.concurrency = chunks.max(1);
        self
    }

    /// Keeps sealed chunks in `store` between runs, so that each is downloaded only once. Without
    /// one, chunks are only cached in memory. See [`ChunkStore`], and [`DiskStore`] for a directory.
    ///
    /// [`DiskStore`]: crate::DiskStore
    #[must_use]
    pub fn with_chunk_store(mut self, store: impl ChunkStore + 'static) -> Self {
        self.store = Some(Arc::new(store));
        self
    }

    /// Sets how many bytes of uncompressed chunks to keep in memory. The default is 32 MiB, and 0
    /// turns the cache off.
    #[must_use]
    pub fn with_cache_size(mut self, bytes: usize) -> Self {
        self.cache = Mutex::new(ChunkCache::new(bytes));
        self
    }

    /// Reuses a verified manifest for `ttl` instead of fetching it again, for callers that ask for
    /// it often, such as several readers started at once. Calls made while it is being fetched wait
    /// for that fetch. A failed fetch is not kept. The default, zero, fetches it on every call.
    #[must_use]
    pub fn with_manifest_ttl(mut self, ttl: Duration) -> Self {
        self.manifest_ttl = ttl;
        self
    }

    /// Fetches the manifest, and checks its signature if a key is set. Call this for every sync:
    /// publishers update the manifest regularly. See [`with_manifest_ttl`](Self::with_manifest_ttl)
    /// to reuse it for a while.
    pub async fn manifest(&self) -> Result<Manifest, SagaError> {
        self.cached_manifest(false).await
    }

    /// The cached manifest if it is recent enough and `latest` is false, or a new one.
    async fn cached_manifest(&self, latest: bool) -> Result<Manifest, SagaError> {
        if self.manifest_ttl.is_zero() {
            return self.verified_manifest().await;
        }
        let mut cached = self.manifest_cache.lock().await;
        if !latest
            && let Some((requested, manifest)) = cached.as_ref()
            && requested.elapsed() < self.manifest_ttl
        {
            return Ok(manifest.clone());
        }
        let requested = Instant::now();
        let manifest = self.verified_manifest().await?;
        *cached = Some((requested, manifest.clone()));
        Ok(manifest)
    }

    async fn verified_manifest(&self) -> Result<Manifest, SagaError> {
        if self.public_keys.is_empty() {
            return Manifest::parse(&self.fetch_manifest().await?);
        }

        match self.signed_manifest().await {
            // The manifest and its signature aren't replaced together, so this may be one of each.
            Err(SagaError::InvalidSignature) => {
                debug!("The saga-sync manifest doesn't match its signature, fetching both again");
                self.signed_manifest().await
            }
            result => result,
        }
    }

    /// Reads the logs of the blocks in `range`, which the stream must fully cover. A stream of
    /// entity records can't be read this way.
    pub fn read_logs(
        &self,
        stream: &Stream,
        range: Range<u64>,
    ) -> Result<LogReader<'_>, SagaError> {
        self.reader(stream, range)
    }

    /// Reads the entity records of the blocks in `range`, which the stream must fully cover. A
    /// stream of logs can't be read this way.
    pub fn read_entities(
        &self,
        stream: &Stream,
        range: Range<u64>,
    ) -> Result<EntityReader<'_>, SagaError> {
        self.reader(stream, range)
    }

    fn reader<R: Record>(
        &self,
        stream: &Stream,
        range: Range<u64>,
    ) -> Result<Reader<'_, R>, SagaError> {
        stream.check_covers(&range)?;
        Ok(Reader {
            client: self,
            stream: stream.clone(),
            range,
            refreshed: false,
            downloaded: VecDeque::new(),
            filters: Filters::default(),
            records: PhantomData,
        })
    }

    async fn signed_manifest(&self) -> Result<Manifest, SagaError> {
        let manifest = self.fetch_manifest().await?;

        let valid = match self.fetch_optional(SIGNATURES).await? {
            Some(envelope) => signature::verify_envelope(&self.public_keys, &manifest, &envelope),
            None => match self.fetch_optional(SIGNATURE).await? {
                Some(bare) => signature::verify_bare(&self.public_keys, &manifest, &bare),
                None => return Err(SagaError::MissingSignature),
            },
        };
        if !valid {
            return Err(SagaError::InvalidSignature);
        }
        Manifest::parse(&manifest)
    }

    /// A chunk's verified, uncompressed content: from memory, from the store, or downloaded.
    async fn chunk(&self, chunk: &Chunk, is_hot: bool) -> Result<Arc<[u8]>, SagaError> {
        if let Some(content) = self.lock_cache().get(&chunk.digest) {
            return Ok(content);
        }
        // A hot head is replaced every time the publisher runs, so storing it is no use.
        let store = self.store.as_deref().filter(|_| !is_hot);
        if let Some(store) = store {
            match store.get(&chunk.digest).await {
                Ok(Some(bytes)) => match decode(chunk, bytes, self.max_chunk_size) {
                    Ok(content) => {
                        let content: Arc<[u8]> = content.into();
                        self.lock_cache().insert(chunk.digest, content.clone());
                        return Ok(content);
                    }
                    Err(e) => warn!(
                        "Downloading {} again, the stored copy is bad: {e}",
                        chunk.file
                    ),
                },
                Ok(None) => {}
                Err(e) => warn!("Could not read {} from the chunk store: {e}", chunk.file),
            }
        }
        if chunk.size > self.max_chunk_size as u64 {
            return Err(SagaError::TooLarge {
                file: chunk.file.clone(),
                limit: self.max_chunk_size,
            });
        }

        let bytes = self
            .fetch(&chunk.file, self.max_chunk_size, self.timeout)
            .await?;
        // Only a chunk that checks out is stored, as it was downloaded.
        let stored = store.map(|_| bytes.clone());
        let content: Arc<[u8]> = decode(chunk, bytes, self.max_chunk_size)?.into();
        if let (Some(store), Some(bytes)) = (store, stored)
            && let Err(e) = store.put(&chunk.digest, &bytes).await
        {
            warn!("Could not save {} to the chunk store: {e}", chunk.file);
        }
        self.lock_cache().insert(chunk.digest, content.clone());
        Ok(content)
    }

    fn lock_cache(&self) -> std::sync::MutexGuard<'_, ChunkCache> {
        self.cache.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn manifest_timeout(&self) -> Duration {
        self.timeout.min(MAX_MANIFEST_TIMEOUT)
    }

    async fn fetch_manifest(&self) -> Result<Vec<u8>, SagaError> {
        self.fetch(MANIFEST, MAX_MANIFEST_SIZE, self.manifest_timeout())
            .await
    }

    async fn fetch_optional(&self, file: &str) -> Result<Option<Vec<u8>>, SagaError> {
        let result = self
            .fetch(file, MAX_SIGNATURE_SIZE, self.manifest_timeout())
            .await;
        match result {
            Ok(bytes) => Ok(Some(bytes)),
            Err(SagaError::Status { status, .. }) if is_missing(status) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Fetches a file, and stops as soon as it is larger than `limit`.
    async fn fetch(
        &self,
        file: &str,
        limit: usize,
        timeout: Duration,
    ) -> Result<Vec<u8>, SagaError> {
        let too_large = || SagaError::TooLarge {
            file: file.to_string(),
            limit,
        };

        let response = self
            .http
            .get(self.url(file)?)
            .timeout(timeout)
            .send()
            .await?;
        if !response.status().is_success() {
            return Err(SagaError::Status {
                file: file.to_string(),
                status: response.status(),
            });
        }
        if response.content_length().is_some_and(|n| n > limit as u64) {
            return Err(too_large());
        }

        let mut bytes = Vec::new();
        let mut body = response.bytes_stream();
        while let Some(part) = body.next().await {
            let part = part?;
            if part.len() > limit - bytes.len() {
                return Err(too_large());
            }
            bytes.extend_from_slice(&part);
        }
        Ok(bytes)
    }

    /// Adds `file` as a single path segment, so a name from the manifest can't point elsewhere.
    fn url(&self, file: &str) -> Result<Url, SagaError> {
        let mut url = self.base_url.clone();
        url.path_segments_mut()
            .map_err(|()| SagaError::InvalidUrl(self.base_url.to_string()))?
            .pop_if_empty()
            .push(file);
        Ok(url)
    }
}

mod sealed {
    pub trait Sealed {}
    impl Sealed for crate::Log {}
    impl Sealed for crate::Entity {}
}

/// What a stream holds: [`Log`]s, or [`Entity`] records. A stream never holds both.
pub trait Record: Sized + sealed::Sealed {
    #[doc(hidden)]
    fn parse(
        chunk: &Chunk,
        content: &[u8],
        range: &Range<u64>,
        stream: &Stream,
    ) -> Result<Vec<Self>, SagaError>;

    #[doc(hidden)]
    fn wanted(&self, _filters: &Filters) -> bool {
        true
    }
}

impl Record for Log {
    fn parse(
        chunk: &Chunk,
        content: &[u8],
        range: &Range<u64>,
        stream: &Stream,
    ) -> Result<Vec<Self>, SagaError> {
        parse_logs(chunk, content, range, stream.transaction_hashes)
    }

    fn wanted(&self, filters: &Filters) -> bool {
        filters
            .addresses
            .as_ref()
            .is_none_or(|addresses| addresses.contains(&self.address))
            && filters
                .event_topics
                .as_ref()
                .is_none_or(|topics| topics.contains(&self.topics[0]))
    }
}

impl Record for Entity {
    fn parse(
        chunk: &Chunk,
        content: &[u8],
        range: &Range<u64>,
        _stream: &Stream,
    ) -> Result<Vec<Self>, SagaError> {
        parse_entities(chunk, content, range)
    }
}

#[doc(hidden)]
#[derive(Default)]
pub struct Filters {
    /// If set, only logs from these contracts are returned.
    addresses: Option<Vec<Address>>,
    /// If set, only logs with these event topics are returned.
    event_topics: Option<Vec<B256>>,
}

/// Reads a range of a stream one chunk at a time. See [`SagaClient::read_logs`].
pub type LogReader<'a> = Reader<'a, Log>;

/// Reads a range of a stream of entity records one chunk at a time. See
/// [`SagaClient::read_entities`].
pub type EntityReader<'a> = Reader<'a, Entity>;

/// Reads a range of a stream one chunk at a time: a [`LogReader`] or an [`EntityReader`].
pub struct Reader<'a, R> {
    client: &'a SagaClient,
    stream: Stream,
    /// The blocks left to read.
    range: Range<u64>,
    refreshed: bool,
    /// The next chunks, starting with the one at the start of `range`.
    downloaded: VecDeque<Download>,
    filters: Filters,
    records: PhantomData<R>,
}

struct Download {
    chunk: Chunk,
    is_hot: bool,
    content: Result<Arc<[u8]>, SagaError>,
}

impl LogReader<'_> {
    /// Only returns logs emitted by these contracts.
    ///
    /// Each one must be among the stream's `trackedAddresses`, when it lists them, so that a wrong
    /// address is an error rather than no logs. Every chunk in the range is still downloaded and
    /// checked.
    pub fn with_addresses(mut self, addresses: &[Address]) -> Result<Self, SagaError> {
        self.check_tracked(addresses, &self.stream.tracked_addresses, "address")?;
        self.filters.addresses = Some(addresses.to_vec());
        Ok(self)
    }

    /// Only returns logs whose event topic (`topics[0]`) is one of these.
    ///
    /// Each one must be among the stream's `trackedEventTopics`, when it lists them.
    pub fn with_event_topics(mut self, topics: &[B256]) -> Result<Self, SagaError> {
        self.check_tracked(topics, &self.stream.tracked_event_topics, "event topic")?;
        self.filters.event_topics = Some(topics.to_vec());
        Ok(self)
    }

    /// Fails unless the stream publishes these optional log fields, such as `transactionHash`, on
    /// every log, so that a stream without them is an error now rather than logs without them later.
    /// With `transactionHash` required, every [`Log::transaction_hash`] is `Some`.
    pub fn require_log_fields(self, fields: &[&str]) -> Result<Self, SagaError> {
        let declared = self.stream.extra_log_fields();
        let missing: Vec<String> = fields
            .iter()
            .filter(|field| !declared.contains(field))
            .map(ToString::to_string)
            .collect();
        if missing.is_empty() {
            return Ok(self);
        }
        Err(SagaError::MissingLogFields {
            stream: self.stream.key.clone(),
            missing,
            declared: declared.iter().map(ToString::to_string).collect(),
        })
    }

    fn check_tracked<T: PartialEq + std::fmt::Display>(
        &self,
        wanted: &[T],
        tracked: &[T],
        what: &str,
    ) -> Result<(), SagaError> {
        // A stream that doesn't list them can't be checked.
        if tracked.is_empty() {
            return Ok(());
        }
        match wanted.iter().find(|value| !tracked.contains(value)) {
            Some(value) => Err(SagaError::NotTracked {
                stream: self.stream.key.clone(),
                what: format!("{what} {value}"),
            }),
            None => Ok(()),
        }
    }
}

impl<R: Record> Reader<'_, R> {
    /// The records of the next chunk, in order, or `None` at the end of the range. The list is
    /// empty if the chunk has no records in the range, or none that the filters keep.
    ///
    /// If the hot head was replaced after the manifest was fetched, this fetches the manifest once
    /// more and continues from the same block. After an error, calling this again retries the same
    /// chunk. Apart from those the filters leave out, records are never skipped or returned twice.
    pub async fn next_chunk(&mut self) -> Result<Option<Vec<R>>, SagaError> {
        while !self.range.is_empty() {
            if self.downloaded.is_empty() {
                self.downloaded = self.download().await;
            }
            let Some(next) = self.downloaded.pop_front() else {
                // `check_covers` rules this out.
                return Err(SagaError::NotCovered {
                    stream: self.stream.key.clone(),
                    from: self.range.start,
                    to: self.range.end,
                });
            };
            // `check_covers` rules this out too, but skipping blocks would be the worst failure.
            if next.chunk.from_block > self.range.start {
                return Err(SagaError::Gap {
                    stream: self.stream.key.clone(),
                    gaps: std::iter::once(self.range.start..next.chunk.from_block).collect(),
                });
            }

            let records = next
                .content
                .and_then(|content| R::parse(&next.chunk, &content, &self.range, &self.stream));
            match records {
                Ok(mut records) => {
                    self.range.start = next.chunk.to_block;
                    records.retain(|record| record.wanted(&self.filters));
                    return Ok(Some(records));
                }
                Err(e) => {
                    // The chunks after this one can't be used until it is read.
                    self.downloaded.clear();
                    if !next.is_hot || self.refreshed || !e.may_be_stale() {
                        return Err(e);
                    }
                    warn!("Fetching the saga-sync manifest again: {e}");
                    self.refresh().await?;
                }
            }
        }
        Ok(None)
    }

    /// Downloads the next few chunks at once.
    async fn download(&self) -> VecDeque<Download> {
        let downloads = self
            .stream
            .chunks_in(&self.range)
            .take(self.client.concurrency)
            .map(|(chunk, is_hot)| async move {
                Download {
                    chunk: chunk.clone(),
                    is_hot,
                    content: self.client.chunk(chunk, is_hot).await,
                }
            });
        join_all(downloads).await.into()
    }

    async fn refresh(&mut self) -> Result<(), SagaError> {
        self.refreshed = true;
        // Not a cached one: it may be the manifest that named the hot head that is gone.
        let stream = self
            .client
            .cached_manifest(true)
            .await?
            .stream(&self.stream.key)?;
        if !self.stream.same_source(&stream) {
            return Err(SagaError::StreamChanged(stream.key));
        }
        stream.check_covers(&self.range)?;
        self.stream = stream;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_names_stay_under_the_base_url() {
        for base in ["https://example.com/v2", "https://example.com/v2/"] {
            let client = SagaClient::new(base).unwrap();
            let url = |file| client.url(file).unwrap().to_string();

            assert_eq!(url("index.json"), "https://example.com/v2/index.json");
            assert_eq!(
                url("../../secret"),
                "https://example.com/v2/..%2F..%2Fsecret"
            );
            assert_eq!(
                url("https://evil.example?x#y"),
                "https://example.com/v2/https:%2F%2Fevil.example%3Fx%23y"
            );
        }
    }

    #[test]
    fn rejects_bad_configuration() {
        for url in ["", "example.com", "file:///tmp", "data:text/plain,hi"] {
            assert!(
                matches!(SagaClient::new(url), Err(SagaError::InvalidUrl(_))),
                "{url}"
            );
        }
        assert!(matches!(
            SagaClient::new("https://example.com")
                .unwrap()
                .with_public_key("0x1234"),
            Err(SagaError::InvalidPublicKey)
        ));
    }
}
