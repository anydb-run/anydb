//! Streaming snapshot and single-key dump encoders built on [`RdbWriter`].

use core::borrow::Borrow;
use std::collections::{BTreeMap, BTreeSet};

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

enum ResizePolicy<'a> {
  Omit,
  SingleDb { db_size: u64, expires_size: u64 },
  PerDb(&'a BTreeMap<u64, (u64, u64)>),
}

fn stream_snapshot_with_resize<I, E, F>(
  entries: I,
  version: RdbVersion,
  resize: ResizePolicy<'_>,
  chunk_bytes: usize,
  mut on_chunk: F,
) -> Result<()>
where
  I: IntoIterator<Item = E>,
  E: Borrow<SnapshotEntry>,
  F: FnMut(Vec<u8>) -> Result<()>,
{
  let threshold = chunk_bytes.max(1);
  let mut writer = RdbWriter::new(version);
  writer.aux(b"valkey-ver", version.valkey_ver());
  writer.aux(b"redis-bits", b"64");
  let mut current_db = None;
  let mut single_db_seen = None;
  let mut emitted_dbs = BTreeSet::new();
  for item in entries {
    let entry = item.borrow();
    if let ResizePolicy::SingleDb { .. } = resize {
      match single_db_seen {
        None => single_db_seen = Some(entry.db_id),
        Some(first_db) if first_db != entry.db_id => {
          return Err(Error::Rdb(
            "multiple databases in single-db snapshot stream",
          ));
        }
        Some(_) => {}
      }
    }
    if current_db != Some(entry.db_id) {
      writer.select_db(entry.db_id)?;
      if emitted_dbs.insert(entry.db_id) {
        match resize {
          ResizePolicy::Omit => {}
          ResizePolicy::SingleDb {
            db_size,
            expires_size,
          } => {
            writer.resize_db(db_size, expires_size)?;
          }
          ResizePolicy::PerDb(per_db) => {
            if let Some(&(db_size, expires_size)) = per_db.get(&entry.db_id) {
              writer.resize_db(db_size, expires_size)?;
            }
          }
        }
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

/// Streams a potentially multi-DB snapshot into bounded byte chunks without
/// materializing the full RDB image.
///
/// Omits the global `RESIZEDB` hint because a single-pass iterator cannot
/// determine per-database counts ahead of the first `SELECTDB`.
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
  on_chunk: F,
) -> Result<()>
where
  I: IntoIterator<Item = E>,
  E: Borrow<SnapshotEntry>,
  F: FnMut(Vec<u8>) -> Result<()>,
{
  if expires_size > db_size {
    return Err(Error::Rdb("expires_size exceeds db_size"));
  }
  stream_snapshot_with_resize(entries, version, ResizePolicy::Omit, chunk_bytes, on_chunk)
}

/// Streams a caller-guaranteed single-database snapshot into bounded byte chunks,
/// emitting `RESIZEDB` once before the first entry and rejecting any second `db_id`.
///
/// # Errors
///
/// Rejects invalid resize counts, multi-database streams, or `on_chunk` failures.
pub fn encode_snapshot_single_db_stream<I, E, F>(
  entries: I,
  version: RdbVersion,
  db_size: u64,
  expires_size: u64,
  chunk_bytes: usize,
  on_chunk: F,
) -> Result<()>
where
  I: IntoIterator<Item = E>,
  E: Borrow<SnapshotEntry>,
  F: FnMut(Vec<u8>) -> Result<()>,
{
  if expires_size > db_size {
    return Err(Error::Rdb("expires_size exceeds db_size"));
  }
  stream_snapshot_with_resize(
    entries,
    version,
    ResizePolicy::SingleDb {
      db_size,
      expires_size,
    },
    chunk_bytes,
    on_chunk,
  )
}

/// Encodes a complete snapshot with accurate per-database `RESIZEDB` hints.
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
  if expires_size > db_size {
    return Err(Error::Rdb("expires_size exceeds db_size"));
  }
  let mut per_db: BTreeMap<u64, (u64, u64)> = BTreeMap::new();
  for entry in entry_li {
    let counts = per_db.entry(entry.db_id).or_insert((0, 0));
    counts.0 = counts
      .0
      .checked_add(1)
      .ok_or(Error::Rdb("snapshot database count overflow"))?;
    if entry.expire_at_ms.is_some() {
      counts.1 = counts
        .1
        .checked_add(1)
        .ok_or(Error::Rdb("snapshot expires count overflow"))?;
    }
  }
  let resize = if per_db.len() <= 1 {
    ResizePolicy::SingleDb {
      db_size,
      expires_size,
    }
  } else {
    ResizePolicy::PerDb(&per_db)
  };
  let mut out = Vec::new();
  stream_snapshot_with_resize(entry_li, version, resize, usize::MAX, |chunk| {
    if out.is_empty() {
      out = chunk;
    } else {
      out.extend_from_slice(&chunk);
    }
    Ok(())
  })?;
  Ok(out)
}
