//! Valkey 9 list, sorted-set and blocking-queue primitives.
//!
//! Lists use a versioned chunk layout whose signed chunk sequences are encoded
//! so a plain range scan keeps logical order. Small lists stay inline in the
//! metadata row; hot append-contended queues promote once to a lock-free
//! AutoID mode backed by 64 length-counter shards. `BLPOP`/`BRPOP` consumers
//! park on one-shot channels and are woken through the per-core mesh inbox.
//! The shared CDC pipeline reports queue tail changes without polling.

#![cfg_attr(docsrs, feature(doc_cfg))]

mod autoid;
mod block;
mod cfg;
mod chunk;
mod engine;
mod error;
mod list;
mod list_block;
mod list_store;
mod wake;
mod zset;

pub use cfg::{
  DEFAULT_CHUNK_ITEM_MAX, DEFAULT_MAX_ITEM_CNT, QueueCfg, blocking_watch_kind, chunk_key,
  decode_i64, encode_i64, queue_head_seq_key, queue_seq_key, watch_cfg,
};
pub use chunk::{decode_chunk, encode_chunk};
pub use engine::ValkeyQueue;
pub use error::{Error, Result};
pub use list::{ListPop, ListSide};
pub use wake::{KeyWakeHandle, KeyWakeInbox, KeyWakeMsg, QueueWake, Waiter, WakeInbox};
pub use zset::{ZPair, ZSetPop, decode_score, encode_score};
