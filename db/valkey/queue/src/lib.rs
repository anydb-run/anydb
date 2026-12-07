//! Valkey 9 list, stream and blocking-queue primitives.
//!
//! Queue data uses the versioned chunk layout from `anydb_valkey_store`, while
//! `BLPOP`/`BRPOP` consumers park on one-shot channels and are woken through
//! the per-core mesh inbox. The shared CDC pipeline reports queue tail changes
//! without polling.

#![cfg_attr(docsrs, feature(doc_cfg))]

mod cfg;
mod chunk;
mod error;
mod wake;

pub use cfg::{DEFAULT_CHUNK_ITEM_MAX, QueueCfg, chunk_key, queue_seq_key, watch_cfg};
pub use chunk::{decode_chunk, encode_chunk};
pub use error::{Error, Result};
pub use wake::{QueueWake, Waiter, WakeInbox};
