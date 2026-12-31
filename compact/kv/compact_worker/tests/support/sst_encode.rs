//! Test-only SST fixture encoder backed by `anydb_kv_format::SstBuilder`.

use anydb_kv_format::{DEFAULT_BLOCK_SIZE, EntryKind, SstBuilder};
use anydb_spi_compact::{CompactErr, CompactResult};

/// Versioned key-value record used in integration test fixtures.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SstEntry {
  /// User key bytes.
  pub key: Vec<u8>,
  /// Monotonic write sequence number used to pick the newest entry per key.
  pub seq: u64,
  /// Value bytes, or `None` for a deletion tombstone.
  pub value: Option<Vec<u8>>,
}

/// Encodes entries sorted by `(key ASC, seq DESC)` into an `anydb_kv_format` SST payload.
pub fn encode_sst(entry_li: &[SstEntry]) -> CompactResult<Vec<u8>> {
  if entry_li.is_empty() {
    return Err(CompactErr::CorruptFormat);
  }
  let mut sorted: Vec<&SstEntry> = entry_li.iter().collect();
  sorted.sort_by(|a, b| a.key.cmp(&b.key).then_with(|| b.seq.cmp(&a.seq)));

  let mut builder = SstBuilder::new(DEFAULT_BLOCK_SIZE).with_small_sst_omit_filter(true);
  let mut last_key: Option<&[u8]> = None;
  for entry in sorted {
    if last_key == Some(entry.key.as_slice()) {
      continue;
    }
    last_key = Some(entry.key.as_slice());
    match &entry.value {
      None => builder
        .push(&entry.key, EntryKind::Delete, &[])
        .map_err(|_| CompactErr::CorruptFormat)?,
      Some(val) => builder
        .push(&entry.key, EntryKind::Put, val)
        .map_err(|_| CompactErr::CorruptFormat)?,
    }
  }
  let built = builder.finish().map_err(|_| CompactErr::CorruptFormat)?;
  Ok(built.bytes)
}
