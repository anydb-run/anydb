//! Valkey 9 list, sorted-set and blocking-queue primitives.
//!
//! Every list, stream and sorted-set row is owned by `anydb_valkey_store`; this
//! crate only composes the shared store transaction, metadata and GC helpers
//! into the higher-level queue commands. Lists keep an O(1) head/tail cursor in
//! the metadata row and versioned chunk rows; streams key entries by a 16-byte
//! ordered identifier and reclaim destroyed consumer groups through the single
//! `SYS_VALKEY_GC` queue. Blocked consumers park on one-shot channels and are
//! woken through the per-core mesh inbox.

#![cfg_attr(docsrs, feature(doc_cfg))]

mod autoid;
mod block;
mod cfg;
mod chunk;
mod engine;
mod error;
mod list;
mod list_block;
mod list_chunk_row;
mod list_ext;
mod list_lpos;
mod list_store;
mod list_trim;
mod stream;
mod stream_claim;
mod stream_entry;
mod stream_group;
mod stream_group_store;
mod stream_key;
mod stream_meta;
mod stream_read;
mod wake;
mod zset_block;

pub use cfg::{
  DEFAULT_CHUNK_ITEM_MAX, DEFAULT_MAX_ITEM_CNT, QueueCfg, chunk_key, decode_i64, encode_i64,
  queue_head_seq_key, queue_seq_key,
};
pub use chunk::{ListChunk, decode_chunk, decode_inline_item_li, decode_list_chunk, encode_chunk};
pub use engine::ValkeyQueue;
pub use error::{Error, Result};
pub use list::{ListPop, ListSide};
pub use stream::{
  AddId, CONSUMER_INACTIVE_NONE, ClaimedEntry, ConsumerInfo, ConsumerPending, GroupInfo,
  GroupReadId, GroupStart, IdBound, PendingEntry, PendingRangeCfg, PendingSummary, STREAM_ID_LEN,
  StreamEntry, StreamId, StreamInfo, StreamRead, StreamReadId, TrimBy, TrimCfg, XAddCfg,
  XAutoClaimCfg, XAutoClaimOutcome, XClaimCfg, XReadCfg, XReadGroupCfg,
};
pub use wake::{FnWake, KeyWakeHandle, KeyWakeInbox, KeyWakeMsg, NoopWake, Waiter};
pub use zset_block::{ZPair, ZSetPop, decode_score, encode_score};
