//! Per-core hybrid block cache and admission picker SPI contracts.
//!
//! Data flows unidirectionally from memory to pipe to disk. All async traits
//! use `!Send` static dispatch without `Arc`, `Mutex`, `RwLock`, or `dyn`.

#![forbid(unsafe_code)]

mod admit;
mod cache;
mod error;
mod key;

pub use admit::{AdmissionPicker, AdmitDecision, CacheHint};
pub use cache::{BlockCache, BlockLoader, CacheStat};
pub use error::{CacheErr, CacheResult};
pub use key::{BLOCK_KEY_LEN, BlockKey, BlockKind, MAX_BLOCK_BYTE, MIN_BLOCK_BYTE};
