//! Streaming snapshot and single-key dump encoders built on [`RdbWriter`].

use core::borrow::Borrow;

use crate::{
  error::{Error, Result},
  rdb::{
    dump::DUMP_VERSION,
    model::SnapshotEntry,
    write::{RdbVersion, RdbWriter},
  },
};

impl RdbWriter {
  /// Starts streaming one bare collection `DUMP` payload with its RDB type and element count.
  pub fn begin_dump_collection(&mut self, value_type: u8, len: u64) {
    self.emit(&[value_type]);
    self.encoded_len(len);
  }

  /// Writes one RDB string element (field, value, list item, or set member) into a bare dump.
  pub fn write_dump_bytes(&mut self, value: &[u8]) {
    self.raw_string(value);
  }

  /// Writes one sorted-set `(member, score)` pair into a bare dump, rejecting NaN scores.
  ///
  /// # Errors
  ///
  /// Rejects `NaN` scores with [`Error::Rdb`].
  pub fn write_dump_zset_item(&mut self, member: &[u8], score: f64) -> Result<()> {
    if score.is_nan() {
      return Err(Error::Rdb("sorted-set score is NaN"));
    }
    let canonical = if score == 0.0 { 0.0 } else { score };
    self.raw_string(member);
    self.emit_le_u64(canonical.to_bits());
    Ok(())
  }

  /// Finalizes a bare `DUMP` stream using the running CRC-64 without a second pass.
  #[must_use]
  pub fn finish_dump(self) -> Vec<u8> {
    self.seal_bare_dump(DUMP_VERSION)
  }
}

/// Streams a snapshot into bounded byte chunks without materializing the full RDB image.
///
/// Each emitted chunk is flushed as soon as the writer buffer reaches
/// `chunk_bytes.max(1)`, preserving byte-for-byte parity with
/// [`super::write::encode_snapshot`].
///
/// # Errors
///
/// Forwards encoding failures or errors returned by `on_chunk`.
pub fn encode_snapshot_stream<I, E, F>(
  entries: I,
  version: RdbVersion,
  db_size: u64,
  expires_size: u64,
  chunk_bytes: usize,
  mut on_chunk: F,
) -> Result<()>
where
  I: IntoIterator<Item = E>,
  E: Borrow<SnapshotEntry>,
  F: FnMut(Vec<u8>) -> Result<()>,
{
  if expires_size > db_size {
    return Err(Error::Rdb("expires_size exceeds db_size"));
  }
  let threshold = chunk_bytes.max(1);
  let mut writer = RdbWriter::new(version);
  writer.aux(b"valkey-ver", version.valkey_ver());
  writer.aux(b"redis-bits", b"64");
  let mut current_db = None;
  let mut resize_emitted = false;
  for item in entries {
    let entry = item.borrow();
    if current_db != Some(entry.db_id) {
      writer.select_db(entry.db_id)?;
      if !resize_emitted {
        writer.resize_db(db_size, expires_size)?;
        resize_emitted = true;
      }
      current_db = Some(entry.db_id);
    }
    writer.entry(entry)?;
    if writer.len() >= threshold {
      on_chunk(writer.take_chunk())?;
    }
  }
  writer.finish();
  if !writer.is_empty() {
    on_chunk(writer.take_chunk())?;
  }
  Ok(())
}

/// Encodes a complete snapshot with one database selection.
///
/// # Errors
///
/// Forwards a record encoding failure.
pub fn encode_snapshot(
  entry_li: &[SnapshotEntry],
  version: RdbVersion,
  db_size: u64,
  expires_size: u64,
) -> Result<Vec<u8>> {
  let mut out = Vec::new();
  encode_snapshot_stream(
    entry_li,
    version,
    db_size,
    expires_size,
    usize::MAX,
    |chunk| {
      if out.is_empty() {
        out = chunk;
      } else {
        out.extend_from_slice(&chunk);
      }
      Ok(())
    },
  )?;
  Ok(out)
}
