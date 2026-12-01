use std::{collections::VecDeque, sync::Arc};

use alloy_primitives::B256;

/// Verified, uncompressed chunks, up to a total size. The least recently used are dropped first.
///
/// Chunks are keyed by digest, so a hot head that has been rewritten is never served from here: the
/// new manifest has another digest for it.
pub struct ChunkCache {
    chunks: VecDeque<(B256, Arc<[u8]>)>,
    size: usize,
    max_size: usize,
}

impl ChunkCache {
    pub fn new(max_size: usize) -> Self {
        Self {
            chunks: VecDeque::new(),
            size: 0,
            max_size,
        }
    }

    pub fn get(&mut self, digest: &B256) -> Option<Arc<[u8]>> {
        let index = self.chunks.iter().position(|(key, _)| key == digest)?;
        let entry = self.chunks.remove(index)?;
        let bytes = entry.1.clone();
        self.chunks.push_back(entry);
        Some(bytes)
    }

    pub fn insert(&mut self, digest: B256, bytes: Arc<[u8]>) {
        if bytes.len() > self.max_size || self.get(&digest).is_some() {
            return;
        }
        while self.size + bytes.len() > self.max_size {
            let Some((_, dropped)) = self.chunks.pop_front() else {
                break;
            };
            self.size -= dropped.len();
        }
        self.size += bytes.len();
        self.chunks.push_back((digest, bytes));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(n: u8) -> B256 {
        B256::repeat_byte(n)
    }

    fn bytes(len: usize) -> Arc<[u8]> {
        vec![0; len].into()
    }

    #[test]
    fn drops_the_least_recently_used_chunk() {
        let mut cache = ChunkCache::new(10);
        cache.insert(key(1), bytes(4));
        cache.insert(key(2), bytes(4));
        assert!(cache.get(&key(1)).is_some());

        cache.insert(key(3), bytes(4));
        assert!(cache.get(&key(1)).is_some());
        assert!(cache.get(&key(2)).is_none());
        assert!(cache.get(&key(3)).is_some());
        assert_eq!(cache.size, 8);
    }

    #[test]
    fn ignores_duplicates_and_chunks_that_do_not_fit() {
        let mut cache = ChunkCache::new(10);
        cache.insert(key(1), bytes(4));
        cache.insert(key(1), bytes(4));
        cache.insert(key(2), bytes(11));
        assert_eq!((cache.chunks.len(), cache.size), (1, 4));
    }
}
