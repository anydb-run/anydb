//! Shared stream, consumer-group, and PEL codecs re-exported for `stream_read` (`VK3_35`).
//!
//! Reuses `storage/stream/codec.rs` and `storage/stream_group/codec.rs` as the single
//! source of truth for all tags, headers, and subkey builders.

use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_repl::StreamId;

pub(super) use super::super::{
  stream::{
    INVALID_ID, STREAM_SUBKEY_TAG, StreamHead as StreamMeta, TAG_STREAM, ZERO_ID,
    decode_entry_reply, decode_subkey_id, entry_subkey, format_id, next_id, parse_exact_id,
  },
  stream_group::{
    ConsumerMeta, GroupMeta, PelEntry, consumer_subkey, cpel_prefix, cpel_subkey, group_subkey,
    pel_prefix, pel_subkey,
  },
};

/// Formats a deleted/trimmed entry reference returned by `XREADGROUP` history reads.
pub(super) fn decode_deleted_entry_reply(id: StreamId) -> Reply {
  Reply::Array(vec![Reply::Bulk(format_id(id)), Reply::NullBulk])
}
