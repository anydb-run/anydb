//! Shared key-suffix cursor codec and page-advance helpers for collection `SCAN` commands.

use anydb_spi_kv::{KeyRange, KvBatch, KvTxn};
use anydb_valkey_lua::ScriptReply as Reply;

use super::{Failure, Result};

const CURSOR_TAG: &[u8] = b"c:";

pub(super) const INVALID_CURSOR: Failure = Failure::Command("ERR invalid cursor");
pub(super) const SCAN_PAGE_SIZE: usize = 256;
pub(super) const DEFAULT_SCAN_COUNT: usize = 10;
pub(super) const MAX_SCAN_WORK: usize = 10_000;

pub(super) fn empty_scan_reply() -> Reply {
  Reply::Array(vec![Reply::Bulk(b"0".to_vec()), Reply::Array(Vec::new())])
}

/// Parses a seekable collection scan cursor (`"0"` starts at the beginning; `"c:<suffix>"` resumes after `<suffix>`).
pub(super) fn decode_key_cursor(raw: &[u8]) -> Result<Option<&[u8]>> {
  if raw == b"0" {
    return Ok(None);
  }
  raw.strip_prefix(CURSOR_TAG).map(Some).ok_or(INVALID_CURSOR)
}

/// Encodes the opaque cursor token resuming strictly after `suffix`.
pub(super) fn encode_key_cursor(suffix: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(CURSOR_TAG.len() + suffix.len());
  out.extend_from_slice(CURSOR_TAG);
  out.extend_from_slice(suffix);
  out
}

/// Builds the lower inclusive KV scan bound `[prefix]` or `[prefix, after, 0x00]`.
pub(super) fn seek_start(prefix: &[u8], after: Option<&[u8]>) -> Vec<u8> {
  let mut start = prefix.to_vec();
  if let Some(last) = after {
    start.reserve(last.len() + 1);
    start.extend_from_slice(last);
    start.push(0);
  }
  start
}

/// Computes the next strictly greater KV key bound after `batch`, returning `None` at `end`.
pub(super) fn advance_page_cursor(batch: &KvBatch, end: &[u8]) -> Result<Option<Vec<u8>>> {
  let last = batch
    .iter()
    .last()
    .map(|(raw_key, _)| raw_key)
    .ok_or(Failure::Storage)?;
  let mut next = last.to_vec();
  next.push(0);
  if !end.is_empty() && next.as_slice() >= end {
    return Ok(None);
  }
  Ok(Some(next))
}

/// Resolves the reply cursor after one scan pass, returning `"0"` once no entries remain.
pub(super) async fn resolve_next_cursor<T: KvTxn>(
  txn: &T,
  cursor: Vec<u8>,
  end: Vec<u8>,
  last_suffix: Option<&[u8]>,
  exhausted: bool,
) -> Result<Vec<u8>> {
  let Some(last) = last_suffix else {
    return Ok(b"0".to_vec());
  };
  if exhausted || (!end.is_empty() && cursor >= end) {
    return Ok(b"0".to_vec());
  }
  let mut probe = KvBatch::new();
  txn
    .scan_into(&KeyRange::forward(cursor, end, 1), &mut probe, None)
    .await?;
  if probe.is_empty() {
    Ok(b"0".to_vec())
  } else {
    Ok(encode_key_cursor(last))
  }
}
