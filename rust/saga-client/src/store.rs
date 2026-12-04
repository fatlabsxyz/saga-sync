//! Storage for sealed chunks that outlives a [`SagaClient`](crate::SagaClient).

use alloy_primitives::B256;

/// What a [`ChunkStore`] can fail with. The reader logs these and carries on without the store.
pub type StoreError = Box<dyn std::error::Error + Send + Sync>;

/// Where a [`SagaClient`](crate::SagaClient) keeps sealed chunks between runs, so that it only
/// downloads each one once. Set it with
/// [`SagaClient::with_chunk_store`](crate::SagaClient::with_chunk_store).
///
/// Chunks are keyed by the sha256 digest of their content, and stored as they were downloaded,
/// usually compressed. A sealed chunk never changes, so an entry never goes stale; hot heads are
/// never stored. Whatever a store returns is checked against the manifest again before it is used,
/// so a store needn't be trusted: a corrupt entry is downloaded again and replaced.
///
/// On wasm the futures don't have to be `Send`, so a store can use `IndexedDB` or other browser
/// APIs. Implement it with `#[async_trait::async_trait]`, or `#[async_trait::async_trait(?Send)]`
/// on wasm.
#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
pub trait ChunkStore: MaybeSendSync {
    /// The bytes stored for `digest`, if any.
    async fn get(&self, digest: &B256) -> Result<Option<Vec<u8>>, StoreError>;

    /// Stores `bytes` for `digest`, replacing what may be there.
    async fn put(&self, digest: &B256, bytes: &[u8]) -> Result<(), StoreError>;
}

/// `Send + Sync`, except on wasm, where the browser's storage APIs are neither.
#[cfg(not(target_arch = "wasm32"))]
pub trait MaybeSendSync: Send + Sync {}
#[cfg(not(target_arch = "wasm32"))]
impl<T: Send + Sync + ?Sized> MaybeSendSync for T {}

/// `Send + Sync`, except on wasm, where the browser's storage APIs are neither.
#[cfg(target_arch = "wasm32")]
pub trait MaybeSendSync {}
#[cfg(target_arch = "wasm32")]
impl<T: ?Sized> MaybeSendSync for T {}

#[cfg(not(target_arch = "wasm32"))]
pub use disk::DiskStore;

#[cfg(not(target_arch = "wasm32"))]
mod disk {
    use std::{
        fs, io,
        path::{Path, PathBuf},
        sync::atomic::{AtomicU64, Ordering},
    };

    use alloy_primitives::B256;

    use super::{ChunkStore, StoreError};

    /// A [`ChunkStore`] in a directory, with one file per chunk.
    ///
    /// Files are written whole and then renamed into place, so a crash never leaves a partial one.
    /// Nothing is ever deleted: the directory grows to the size of every sealed chunk read, about
    /// the size of the published files. It uses blocking file I/O, which briefly holds up the
    /// thread that reads a chunk.
    #[derive(Debug, Clone)]
    pub struct DiskStore {
        dir: PathBuf,
    }

    impl DiskStore {
        /// Uses `dir`, which is created if it doesn't exist.
        pub fn new(dir: impl Into<PathBuf>) -> io::Result<Self> {
            let dir = dir.into();
            fs::create_dir_all(&dir)?;
            Ok(Self { dir })
        }

        fn path(&self, digest: &B256) -> PathBuf {
            self.dir.join(format!("{digest:x}.chunk"))
        }
    }

    /// Makes temporary names unique within this process; the process id covers the rest.
    static NEXT_TEMP: AtomicU64 = AtomicU64::new(0);

    fn write_atomically(path: &Path, bytes: &[u8]) -> io::Result<()> {
        let temp = path.with_extension(format!(
            "{}.{}.tmp",
            std::process::id(),
            NEXT_TEMP.fetch_add(1, Ordering::Relaxed)
        ));
        let written = fs::write(&temp, bytes).and_then(|()| fs::rename(&temp, path));
        if written.is_err() {
            let _ = fs::remove_file(&temp);
        }
        written
    }

    #[async_trait::async_trait]
    impl ChunkStore for DiskStore {
        async fn get(&self, digest: &B256) -> Result<Option<Vec<u8>>, StoreError> {
            match fs::read(self.path(digest)) {
                Ok(bytes) => Ok(Some(bytes)),
                Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
                Err(e) => Err(e.into()),
            }
        }

        async fn put(&self, digest: &B256, bytes: &[u8]) -> Result<(), StoreError> {
            Ok(write_atomically(&self.path(digest), bytes)?)
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        fn temp_dir() -> PathBuf {
            let unique = format!(
                "saga-client-disk-store-{}-{}",
                std::process::id(),
                NEXT_TEMP.fetch_add(1, Ordering::Relaxed)
            );
            std::env::temp_dir().join(unique)
        }

        #[test]
        fn stores_and_replaces_chunks() {
            let dir = temp_dir();
            let store = DiskStore::new(&dir).unwrap();
            let digest = B256::repeat_byte(1);
            futures::executor::block_on(async {
                assert_eq!(store.get(&digest).await.unwrap(), None);
                store.put(&digest, b"first").await.unwrap();
                assert_eq!(store.get(&digest).await.unwrap().unwrap(), b"first");
                store.put(&digest, b"second").await.unwrap();
                assert_eq!(store.get(&digest).await.unwrap().unwrap(), b"second");
            });
            // Only the chunk is left: no temporary files.
            assert_eq!(fs::read_dir(&dir).unwrap().count(), 1);
            fs::remove_dir_all(dir).unwrap();
        }
    }
}
