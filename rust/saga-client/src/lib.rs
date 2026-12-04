#![doc = include_str!("../README.md")]

mod cache;
mod chunk;
mod client;
mod error;
mod manifest;
mod quantity;
mod signature;
mod store;

pub use chunk::{Entity, Log};
pub use client::{EntityReader, LogReader, Reader, Record, SagaClient};
pub use error::{RecordKind, SagaError};
pub use manifest::{Chunk, Manifest, Stream};
#[cfg(not(target_arch = "wasm32"))]
pub use store::DiskStore;
pub use store::{ChunkStore, MaybeSendSync, StoreError};
